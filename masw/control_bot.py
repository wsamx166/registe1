"""
Unified Control Bot (PTB) + Pyrogram worker (Final Fix)
- Fix: Monitors both Channels AND Groups.
- Fix: Uses Regex to find t.me links even if Telegram doesn't mark them as entities.
- Fix: Checks both Message Text and Media Captions.
"""

import asyncio
import logging
import os
import sqlite3
import json
import re
from typing import Optional
from contextlib import suppress

from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.ext import (
    Application, CommandHandler, CallbackQueryHandler, MessageHandler, filters, ContextTypes
)
from pyrogram import Client, filters as pyrogram_filters, enums
from pyrogram.handlers import MessageHandler as PyroMessageHandler
from pyrogram.types import Message
from pyrogram.errors import (
    UserAlreadyParticipant, PeerIdInvalid, InviteHashExpired, RPCError, FloodWait, UsernameInvalid
)

# -------------------- ⚠️ CONFIG (إعدادات) --------------------
from dotenv import load_dotenv

load_dotenv()

# استبدل القيم هنا إذا لم تستخدم ملف .env
BOT_TOKEN = os.getenv("BOT_TOKEN", "YOUR_BOT_TOKEN_HERE")
API_ID = int(os.getenv("API_ID", "123456"))
API_HASH = os.getenv("API_HASH", "YOUR_API_HASH")
OWNER_ID = int(os.getenv("OWNER_ID", "123456789"))
SESSION_NAME = os.getenv("SESSION_NAME", "my_userbot")

DB_NAME = 'control_system.db'
TASK_POLL_INTERVAL = 5
TASK_CHECK_INTERVAL = 3
LIGHTS_DIR = 'lights_state'

logging.basicConfig(
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    level=logging.INFO
)
logger = logging.getLogger(__name__)

UserClient: Optional[Client] = None
ControlBotApp: Optional[Application] = None

# -------------------- Database Helpers --------------------

def get_db_connection():
    return sqlite3.connect(DB_NAME)

def init_db():
    conn = get_db_connection()
    cursor = conn.cursor()
    cursor.execute("CREATE TABLE IF NOT EXISTS states (user_id INTEGER PRIMARY KEY, state TEXT)")
    cursor.execute("CREATE TABLE IF NOT EXISTS watched_channels (channel_id INTEGER PRIMARY KEY, channel_title TEXT, requester_id INTEGER)")
    cursor.execute("CREATE TABLE IF NOT EXISTS forward_rules (rule_id INTEGER PRIMARY KEY AUTOINCREMENT, source_id INTEGER NOT NULL, destination_id INTEGER NOT NULL, requester_id INTEGER NOT NULL, UNIQUE(source_id, destination_id))")
    cursor.execute("CREATE TABLE IF NOT EXISTS tasks (task_id INTEGER PRIMARY KEY AUTOINCREMENT, requester_id INTEGER NOT NULL, type TEXT NOT NULL, data TEXT, status TEXT NOT NULL, result TEXT)")
    conn.commit()
    conn.close()

# State
def get_state(user_id: int):
    conn = get_db_connection()
    cur = conn.cursor()
    cur.execute("SELECT state FROM states WHERE user_id = ?", (user_id,))
    res = cur.fetchone()
    conn.close()
    return res[0] if res else None

def set_state(user_id: int, state: str):
    conn = get_db_connection()
    conn.execute("REPLACE INTO states (user_id, state) VALUES (?, ?)", (user_id, state))
    conn.commit()
    conn.close()

def clear_state(user_id: int):
    conn = get_db_connection()
    conn.execute("DELETE FROM states WHERE user_id = ?", (user_id,))
    conn.commit()
    conn.close()

# Watched Channels
def add_watched_channel(channel_id: int, channel_title: str, requester_id: int):
    conn = get_db_connection()
    cur = conn.cursor()
    cur.execute("INSERT OR IGNORE INTO watched_channels (channel_id, channel_title, requester_id) VALUES (?, ?, ?)", (channel_id, channel_title, requester_id))
    conn.commit()
    aff = cur.rowcount
    conn.close()
    return aff > 0

def get_all_watched_channels():
    conn = get_db_connection()
    cur = conn.cursor()
    cur.execute("SELECT channel_id, channel_title FROM watched_channels")
    rows = cur.fetchall()
    conn.close()
    return rows

def remove_watched_channel(channel_id: int):
    conn = get_db_connection()
    cur = conn.cursor()
    cur.execute("DELETE FROM watched_channels WHERE channel_id = ?", (channel_id,))
    conn.commit()
    aff = cur.rowcount
    conn.close()
    return aff > 0

# Forward Rules
def add_forward_rule(src, dst, req):
    conn = get_db_connection()
    try:
        conn.execute("INSERT INTO forward_rules (source_id, destination_id, requester_id) VALUES (?, ?, ?)", (src, dst, req))
        conn.commit()
        return True
    except sqlite3.IntegrityError:
        return False
    finally:
        conn.close()

def get_forward_rules():
    conn = get_db_connection()
    cur = conn.cursor()
    cur.execute("SELECT source_id, destination_id FROM forward_rules")
    rows = cur.fetchall()
    conn.close()
    return rows

# Tasks
def add_task(req, type, data):
    conn = get_db_connection()
    cur = conn.cursor()
    cur.execute("INSERT INTO tasks (requester_id, type, data, status) VALUES (?, ?, ?, 'PENDING')", (req, type, json.dumps(data)))
    tid = cur.lastrowid
    conn.commit()
    conn.close()
    return tid

def get_pending_task():
    conn = get_db_connection()
    cur = conn.cursor()
    cur.execute("SELECT * FROM tasks WHERE status = 'PENDING' LIMIT 1")
    row = cur.fetchone()
    if row:
        cur.execute("UPDATE tasks SET status = 'PROCESSING' WHERE task_id = ?", (row[0],))
        conn.commit()
        data = {
            'task_id': row[0], 'requester_id': row[1], 'type': row[2],
            'data': json.loads(row[3]) if row[3] else {}, 'status': 'PROCESSING', 'result': row[5]
        }
        conn.close()
        return data
    conn.close()
    return None

def set_task_completed(tid, result):
    conn = get_db_connection()
    conn.execute("UPDATE tasks SET status = 'COMPLETED', result = ? WHERE task_id = ?", (result, tid))
    conn.commit()
    conn.close()

def get_completed_task(req):
    conn = get_db_connection()
    cur = conn.cursor()
    cur.execute("SELECT task_id, result FROM tasks WHERE requester_id = ? AND status = 'COMPLETED' ORDER BY task_id LIMIT 1", (req,))
    row = cur.fetchone()
    conn.close()
    return row

def delete_task(tid):
    conn = get_db_connection()
    conn.execute("DELETE FROM tasks WHERE task_id = ?", (tid,))
    conn.commit()
    conn.close()

# -------------------- Pyrogram Tasks --------------------

async def find_common_chats_pyrogram(client: Client, user_to_check: str) -> str:
    try:
        try:
            user_info = await client.get_users(user_to_check)
        except Exception:
            return f"❌ لم يتم العثور على المستخدم `{user_to_check}`"
        
        common = []
        try:
            # استخدام مهلة زمنية
            async def _fetch():
                return await client.get_common_chats(user_to_check)
            chats = await asyncio.wait_for(_fetch(), timeout=20)
        except asyncio.TimeoutError:
            return "❌ انتهى الوقت أثناء البحث."
        
        if not chats:
            return f"ℹ️ لا توجد مجموعات مشتركة مع {user_info.first_name}"
            
        res = f"✅ ** المجموعات التي يتواجد بها{user_info.first_name}:**\n"
        for c in chats:
            res += f"- {c.title or c.first_name} (`{c.id}`)\n"
        return res
    except Exception as e:
        return f"❌ خطأ: {e}"

async def watch_all_chats_pyrogram(client: Client, req_id: int) -> str:
    try:
        count = 0
        added = 0
        async for dialog in client.get_dialogs():
            if dialog.chat.type in [enums.ChatType.CHANNEL, enums.ChatType.SUPERGROUP, enums.ChatType.GROUP]:
                count += 1
                if add_watched_channel(dialog.chat.id, dialog.chat.title or "Unknown", req_id):
                    added += 1
        return f"✅ تم فحص {count} دردشة. تمت إضافة {added} جديدة للمراقبة."
    except Exception as e:
        return f"❌ خطأ: {e}"

# -------------------- 🔥 MONITOR & AUTO JOIN LOGIC 🔥 --------------------

# تعبير نمطي قوي لاستخراج أي رابط تيليجرام
LINK_REGEX = re.compile(r"(https?://)?(t\.me|telegram\.me)/(?:\+|joinchat/)?([a-zA-Z0-9_\-]+)")

async def channel_monitor_handler(client: Client, message: Message):
    try:
        chat_id = message.chat.id
        
        # 1. استخراج النص (سواء رسالة نصية أو شرح صورة/فيديو)
        text_content = message.text or message.caption or ""
        
        # 2. البحث عن الروابط والانضمام (Auto-Join)
        # نبحث في النص باستخدام Regex لضمان التقاط كل شيء
        if text_content:
            found_links = LINK_REGEX.findall(text_content)
            # found_links ستكون قائمة من tuples. الرابط الكامل يحتاج إعادة بناء أحياناً
            # لكن Pyrogram join_chat ذكي، يمكنه أخذ t.me/xyz مباشرة
            
            # نجمع الروابط المكتشفة
            links_to_join = []
            for match in found_links:
                # match[2] هو الجزء المهم (الـ slug أو الـ hash)
                # نعيد بناء رابط بسيط
                slug = match[2]
                if "joinchat" in match[0] or "+" in text_content: 
                     # روابط الدعوة الخاصة
                     full_link = f"https://t.me/+{slug}"
                else:
                     # روابط عامة (username)
                     full_link = slug
                
                links_to_join.append(full_link)

            # محاولة الانضمام
            for link in links_to_join:
                try:
                    # تخطي الروابط القصيرة جداً التي قد تكون خطأ
                    if len(link) < 4: continue
                    
                    logger.info(f"🔎 Found link: {link} in chat {chat_id}")
                    joined = await client.join_chat(link)
                    logger.info(f"✅ Joined: {joined.title}")
                    
                    # إضافة الجديد للمراقبة فوراً
                    add_watched_channel(joined.id, joined.title or "New Chat", OWNER_ID)
                    try:
                            # OWNER_ID هو ID الحساب المساعد (المستخدم البوت)
                        message_text = "مجرد رقم في المجموعه"
                            # إرسال ID الحساب إلى الدردشة المنضمة حديثاً
                        await client.send_message(joined.id, message_text)
                        logger.info(f"✅ Sent ID {message_text} to {joined.title}")
                    except Exception as send_e:
                            # قد يفشل الإرسال في القنوات التي لا تسمح بالرسائل
                        logger.warning(f"⚠️ Failed to send ID to {joined.title}: {send_e}")
                except UserAlreadyParticipant:
                    pass
                except FloodWait as e:
                    logger.warning(f"⚠️ FloodWait: Sleeping {e.value} seconds")
                    # لا ننتظر فعلياً هنا لكي لا نعطل البوت، فقط نتجاهل الرابط حالياً
                    pass 
                except (InviteHashExpired, PeerIdInvalid, UsernameInvalid):
                    pass
                except Exception as e:
                    # أخطاء أخرى (مثل المجموعات الممتلئة)
                    pass

        # 3. إعادة التوجيه (Forwarding Rules)
        # فقط للقنوات الموجودة في قاعدة قواعد التوجيه
        rules = get_forward_rules()
        for src, dst in rules:
            if chat_id == src:
                try:
                    await message.forward(dst)
                except Exception as e:
                    logger.error(f"Forward error {src}->{dst}: {e}")

    except Exception as e:
        logger.error(f"Monitor error: {e}")

async def worker_loop(client: Client):
    logger.info("Worker loop started.")
    while True:
        task = get_pending_task()
        if task:
            try:
                res = "Done"
                if task['type'] == 'FIND_COMMON_CHATS':
                    res = await find_common_chats_pyrogram(client, task['data'].get('user_to_check'))
                elif task['type'] == 'WATCH_ALL_CHATS':
                    res = await watch_all_chats_pyrogram(client, task['requester_id'])
                elif task['type'] == 'ADD_FORWARD_RULE':
                    ok = add_forward_rule(task['data']['source_id'], task['data']['destination_id'], task['requester_id'])
                    res = "✅ تم إضافة القاعدة." if ok else "⚠️ فشل (قد تكون مكررة)."
                else:
                    res = "❌ أمر غير معروف"
                set_task_completed(task['task_id'], res)
            except Exception as e:
                set_task_completed(task['task_id'], f"Error: {e}")
        await asyncio.sleep(TASK_POLL_INTERVAL)

# -------------------- PTB Handlers --------------------
# New function: Generates the main keyboard
def get_main_keyboard(is_owner: bool) -> InlineKeyboardMarkup:
    # الأزرار العامة (للجميع)
    keyboard = [
        [InlineKeyboardButton("🔍 المجموعات المشتركة مع الحساب", callback_data='find_common_chats')]
    ]

    # أزرار المطور فقط
    if is_owner:
        keyboard.extend([
            [InlineKeyboardButton("➕ إضافة قناة للمراقبة يدوياً", callback_data='start_add_watch')],
            [InlineKeyboardButton("📋 قائمة المراقبة", callback_data='list_watched')],
            [InlineKeyboardButton("⚙️ إعادة توجيه الرسائل", callback_data='start_add_forward_rule')],
            [InlineKeyboardButton("🔥 تحديث ومراقبة جميع قنواتي", callback_data='watch_all_command')],
        ])
    return InlineKeyboardMarkup(keyboard)

async def start_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    user = update.message.from_user
    user_id = user.id
    is_owner = (user_id == OWNER_ID)
    
    # استخدام الدالة الجديدة لإنشاء لوحة المفاتيح
    reply_markup = get_main_keyboard(is_owner)
    
    welcome_text = f"أهلاً {user.first_name}!\n"
    if is_owner:
        welcome_text += "أنت المطور 👨‍💻. لديك صلاحيات كاملة للتحكم في الحساب."
    else:
        welcome_text += "يمكنك معرفه ما هيه المجموعات التي يتواجد بها حساب معين "

    await update.message.reply_text(welcome_text, reply_markup=reply_markup)

async def btn_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    
    uid = query.from_user.id
    data = query.data
    is_owner = (uid == OWNER_ID)
    
    # --- 1. زر العودة للقائمة الرئيسية (الجديد) ---
    if data == 'go_back':
        reply_markup = get_main_keyboard(is_owner)
        await query.edit_message_text(
            "🏠 **القائمة الرئيسية**", 
            reply_markup=reply_markup,
            parse_mode='Markdown'
        )
        # مسح أي حالة سابقة عند العودة
        clear_state(uid) 
        return
        
    # لوحة مفاتيح موحدة لزر العودة لجميع القوائم الفرعية
    back_kb_markup = InlineKeyboardMarkup([[InlineKeyboardButton("العودة للقائمة الرئيسية 🏠", callback_data='go_back')]])
    
    # --- 2. الميزة العامة: المجموعات المشتركة ---
    # تم تحديث الاسم من 'find_common' إلى 'find_common_chats' ليطابق القائمة الجديدة
    if data == 'find_common_chats':
        set_state(uid, 'wait_username')
        await query.edit_message_text(
            "✅ **البحث عن المجموعات**\n"
            "أرسل الآن **المعرف (Username) أو ID** للشخص الذي تريد البحث عنه.",
            reply_markup=back_kb_markup, # إضافة زر العودة هنا
            parse_mode='Markdown'
        )
        return

    # --- 3. التحقق من المطور والتعامل مع الأوامر المتبقية ---
    if not is_owner:
        await query.message.reply_text("⛔️ عذراً، هذا الخيار متاح للمطور فقط.")
        return

    # تم تحديث الاسم من 'watch_all' إلى 'watch_all_command'
    if data == 'watch_all_command':
        add_task(uid, 'WATCH_ALL_CHATS', {})
        await query.edit_message_text(
            "⏳ تم إرسال أمر تحديث القنوات. سيتم إخطارك عند اكتماله.",
            reply_markup=back_kb_markup # إضافة زر العودة هنا
        )
    
    # تم تحديث الاسم من 'add_watch' إلى 'start_add_watch'
    elif data == 'start_add_watch':
        set_state(uid, 'wait_channel')
        await query.edit_message_text(
            "أرسل معرف القناة/المجموعة لإضافتها.",
            reply_markup=back_kb_markup # إضافة زر العودة هنا
        )
    
    # تم تحديث الاسم من 'list_watch' إلى 'list_watched'
    elif data == 'list_watched':
        # نستخدم دالة مساعدة جديدة لطباعة القائمة وتضمين زر العودة
        await _print_watched_list(query)
    
    # تم تحديث الاسم من 'del_' إلى 'unwatch_'
    elif data.startswith('unwatch_'):
        cid = int(data.split('_')[1])
        remove_watched_channel(cid)
        await query.answer("🗑️ تم الحذف.")
        # تحديث القائمة بعد الحذف
        await _print_watched_list(query)

    # تم تحديث الاسم من 'del_' إلى 'unwatch_'
    elif data.startswith('del_'):
        # تحويل الأزرار القديمة (del_) إلى الطريقة الجديدة (unwatch_) لتجنب الخطأ
        cid = int(data.split('_')[1])
        remove_watched_channel(cid)
        await query.answer("🗑️ تم الحذف.")
        await _print_watched_list(query)
        
    # تم تحديث الاسم من 'fwd_rule' إلى 'start_add_forward_rule'
    elif data == 'start_add_forward_rule':
        set_state(uid, 'wait_src')
        await query.edit_message_text(
            "➡️ **إنشاء قاعدة توجيه.**\nأرسل ID القناة **المصدر**.",
            reply_markup=back_kb_markup # إضافة زر العودة هنا
        )
        
# -----------------------------------------------------------------
# **دالة مساعدة لطباعة قائمة المراقبة**
async def _print_watched_list(query):
    chans = get_all_watched_channels()
    text = "📺 **قنوات المراقبة:**\n\n"
    buttons = []
    
    if not chans:
        text += "قائمة المراقبة فارغة."
    else:
        for cid, title in chans:
            # يجب أن نستخدم 'unwatch_' كـ callback_data
            text += f"- {title} (ID `{cid}`)\n"
            buttons.append([InlineKeyboardButton(f"❌ حذف {title}", callback_data=f"unwatch_{cid}")])
    
    # إضافة زر العودة في نهاية القائمة
    buttons.append([InlineKeyboardButton("العودة للقائمة الرئيسية 🏠", callback_data='go_back')])
    
    await query.edit_message_text(text, reply_markup=InlineKeyboardMarkup(buttons), parse_mode='Markdown')

async def text_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    uid = update.effective_user.id
    st = get_state(uid)
    if not st: return
    text = update.message.text.strip()

    if st == 'wait_username': # للجميع
        clear_state(uid)
        tid = add_task(uid, 'FIND_COMMON_CHATS', {'user_to_check': text})
        m = await update.message.reply_text("جاري البحث...")
        for _ in range(120):
            await asyncio.sleep(TASK_CHECK_INTERVAL)
            res = get_completed_task(uid)
            if res and res[0] == tid:
                await m.edit_text(res[1])
                delete_task(res[0])
                return
        await m.edit_text("انتهى الوقت.")

    if uid != OWNER_ID: return # باقي الأوامر للمطور

    if st == 'wait_channel':
        clear_state(uid)
        try:
            chat = await context.bot.get_chat(text)
            add_watched_channel(chat.id, chat.title or "Chat", uid)
            await update.message.reply_text("✅ تم الإضافة.")
        except:
            await update.message.reply_text("❌ لم أتمكن من العثور عليها. تأكد أن البوت مشرف أو العضوية عامة.")
    
    elif st == 'wait_src':
        context.user_data['src'] = text
        set_state(uid, 'wait_dst')
        await update.message.reply_text("الآن أرسل ID القناة **الوجهة**.")
    
    elif st == 'wait_dst':
        clear_state(uid)
        src = int(context.user_data['src'])
        try:
            dst = int(text)
            add_task(uid, 'ADD_FORWARD_RULE', {'source_id': src, 'destination_id': dst})
            await update.message.reply_text("تم إرسال طلب إضافة القاعدة للعامل.")
        except:
            await update.message.reply_text("الرقم غير صحيح.")

# -------------------- Runners --------------------

async def ptb_main():
    app = Application.builder().token(BOT_TOKEN).build()
    app.add_handler(CommandHandler('start', start_command))
    app.add_handler(CallbackQueryHandler(btn_callback))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, text_handler))
    
    await app.initialize()
    await app.start()
    await app.updater.start_polling()
    
    # Keep alive
    try:
        while True: await asyncio.sleep(3600)
    except asyncio.CancelledError:
        await app.updater.stop()
        await app.stop()

async def pyro_main():
    client = Client(SESSION_NAME, api_id=API_ID, api_hash=API_HASH)
    
    # تعديل الفلتر ليشمل المجموعات والقنوات وكل الرسائل الواردة
    # استخدام group | channel يضمن التقاط الرسائل من كليهما
    monitor_filter = (pyrogram_filters.group | pyrogram_filters.channel) & pyrogram_filters.incoming
    client.add_handler(PyroMessageHandler(channel_monitor_handler, monitor_filter))
    
    await client.start()
    
    # اختياري: تحديث قاعدة البيانات عند البدء
    # await watch_all_chats_pyrogram(client, OWNER_ID)
    
    await worker_loop(client)
    await client.stop()

async def main():
    init_db()
    if not os.path.exists(LIGHTS_DIR): os.makedirs(LIGHTS_DIR)
    
    # تشغيل الاثنين معاً
    await asyncio.gather(ptb_main(), pyro_main())

if __name__ == '__main__':
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
    except Exception as e:
        print(f"Error: {e}")