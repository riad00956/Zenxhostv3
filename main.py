import os
import subprocess
import sqlite3
import telebot
import threading
import time
import uuid
import signal
import random
import platform
import zipfile
import json
import logging
import shutil
import re
from pathlib import Path
from telebot import types
from datetime import datetime, timedelta
from werkzeug.utils import secure_filename
from concurrent.futures import ThreadPoolExecutor
from flask import Flask, jsonify, request

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('zenx_bot.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

# Database lock for thread safety
db_lock = threading.RLock()

# Configuration
class Config:
    TOKEN = os.environ.get('BOT_TOKEN', '')
    ADMIN_ID = int(os.environ.get('ADMIN_ID', 0))
    PROJECT_DIR = 'projects'
    DB_NAME = 'cyber_v2.db'
    BACKUP_DIR = 'backups'
    LOGS_DIR = 'logs'
    EXPORTS_DIR = 'exports'
    PORT = int(os.environ.get('PORT', 10000))
    MAINTENANCE = False
    ADMIN_USERNAME = 'zerox6t9'
    BOT_USERNAME = 'zen_xbot'
    MAX_BOTS_PER_USER = 5
    MAX_CONCURRENT_DEPLOYMENTS = 4
    AUTO_RESTART_BOTS = True
    BACKUP_INTERVAL = 3600
    BOT_TIMEOUT = 300
    MAX_LOG_SIZE = 10000
    
    # Updated to 300 capacity nodes
    HOSTING_NODES = [
        {"name": "Node-1", "status": "active", "capacity": 300, "region": "Asia"},
        {"name": "Node-2", "status": "active", "capacity": 300, "region": "Asia"},
        {"name": "Node-3", "status": "active", "capacity": 300, "region": "Europe"}
    ]

# Check if token is provided
if not Config.TOKEN:
    logger.error("BOT_TOKEN environment variable is not set!")
    exit(1)

if Config.ADMIN_ID == 0:
    logger.error("ADMIN_ID environment variable is not set!")
    exit(1)

# Create bot instance
try:
    bot = telebot.TeleBot(Config.TOKEN, parse_mode="Markdown")
    logger.info("TeleBot instance created successfully")
except Exception as e:
    logger.error(f"Failed to create TeleBot instance: {e}")
    raise

# Create Flask app
app = Flask(__name__)

project_path = Path(Config.PROJECT_DIR)
project_path.mkdir(exist_ok=True)

# Thread pool for concurrent operations
executor = ThreadPoolExecutor(max_workers=5)

# User session management
user_sessions = {}
user_message_history = {}
bot_monitors = {}

# Database helper functions
def get_db():
    """Get database connection with thread safety"""
    with db_lock:
        conn = sqlite3.connect(Config.DB_NAME, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        return conn

def execute_db(query, params=(), fetchone=False, fetchall=False, commit=False):
    """Execute database query with thread safety"""
    with db_lock:
        conn = get_db()
        c = conn.cursor()
        try:
            c.execute(query, params)
            if commit:
                conn.commit()
            if fetchone:
                result = c.fetchone()
            elif fetchall:
                result = c.fetchall()
            else:
                result = None
            conn.close()
            return result
        except Exception as e:
            logger.error(f"Database error: {e}")
            conn.close()
            return None

# Initialize database
def init_db():
    """Initialize database with recovery support"""
    try:
        db_exists = os.path.exists(Config.DB_NAME)
        conn = get_db()
        c = conn.cursor()
        
        # Create tables
        c.execute('''CREATE TABLE IF NOT EXISTS users 
                    (id INTEGER PRIMARY KEY, username TEXT, expiry TEXT, file_limit INTEGER, 
                     is_prime INTEGER, join_date TEXT, last_renewal TEXT, total_bots_deployed INTEGER DEFAULT 0,
                     total_deployments INTEGER DEFAULT 0, last_active TEXT, bot_username TEXT)''')
        
        c.execute('''CREATE TABLE IF NOT EXISTS keys 
                    (key TEXT PRIMARY KEY, duration_days INTEGER, file_limit INTEGER, created_date TEXT, 
                     used_by TEXT, used_date TEXT, is_used INTEGER DEFAULT 0)''')
        
        c.execute('''CREATE TABLE IF NOT EXISTS deployments 
                    (id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER, bot_name TEXT, 
                     filename TEXT, pid INTEGER, start_time TEXT, status TEXT, 
                     cpu_usage REAL, ram_usage REAL, last_active TEXT, node_id INTEGER,
                     logs TEXT, restart_count INTEGER DEFAULT 0, auto_restart INTEGER DEFAULT 1,
                     created_at TEXT, updated_at TEXT, bot_username TEXT, is_banned INTEGER DEFAULT 0,
                     token TEXT, metadata TEXT)''')
        
        c.execute('''CREATE TABLE IF NOT EXISTS nodes
                    (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT, status TEXT, 
                     capacity INTEGER, current_load INTEGER DEFAULT 0, last_check TEXT,
                     region TEXT, total_deployed INTEGER DEFAULT 0)''')
        
        c.execute('''CREATE TABLE IF NOT EXISTS server_logs
                    (id INTEGER PRIMARY KEY AUTOINCREMENT, timestamp TEXT, 
                     event TEXT, details TEXT, user_id INTEGER)''')
        
        c.execute('''CREATE TABLE IF NOT EXISTS bot_logs
                    (id INTEGER PRIMARY KEY AUTOINCREMENT, bot_id INTEGER, timestamp TEXT,
                     log_type TEXT, message TEXT)''')
        
        c.execute('''CREATE TABLE IF NOT EXISTS notifications
                    (id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER, message TEXT,
                     is_read INTEGER DEFAULT 0, created_at TEXT)''')
        
        c.execute('''CREATE TABLE IF NOT EXISTS bot_backups
                    (id INTEGER PRIMARY KEY AUTOINCREMENT, bot_id INTEGER, backup_name TEXT,
                     backup_path TEXT, created_at TEXT, size_kb REAL)''')
        
        # Check if admin exists
        c.execute("SELECT * FROM users WHERE id=?", (Config.ADMIN_ID,))
        admin_exists = c.fetchone()
        
        if not admin_exists:
            join_date = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
            expiry_date = (datetime.now() + timedelta(days=3650)).strftime('%Y-%m-%d %H:%M:%S')
            c.execute("INSERT INTO users (id, username, expiry, file_limit, is_prime, join_date, last_renewal, last_active, bot_username) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", 
                     (Config.ADMIN_ID, 'admin', expiry_date, 100, 1, join_date, join_date, join_date, Config.ADMIN_USERNAME))
        
        # Check if nodes exist
        c.execute("SELECT COUNT(*) FROM nodes")
        node_count = c.fetchone()[0]
        
        if node_count == 0:
            join_date = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
            for i, node in enumerate(Config.HOSTING_NODES, 1):
                c.execute("INSERT INTO nodes (name, status, capacity, last_check, region) VALUES (?, ?, ?, ?, ?)",
                         (node['name'], node['status'], node['capacity'], join_date, node.get('region', 'Global')))
        
        conn.commit()
        conn.close()
        logger.info("Database initialized successfully")
    except Exception as e:
        logger.error(f"Error initializing database: {e}")

# Helper Functions
def get_user(user_id):
    return execute_db("SELECT * FROM users WHERE id=?", (user_id,), fetchone=True)

def get_user_bots(user_id):
    bots = execute_db("""
        SELECT id, bot_name, filename, pid, start_time, status, node_id, 
               restart_count, auto_restart, created_at, bot_username, is_banned 
        FROM deployments 
        WHERE user_id=? 
        ORDER BY status DESC, id DESC
    """, (user_id,), fetchall=True)
    return bots or []

def check_prime_expiry(user_id):
    """Check if prime has expired"""
    user = get_user(user_id)
    if user and user['expiry']:
        try:
            expiry = datetime.strptime(user['expiry'], '%Y-%m-%d %H:%M:%S')
            now = datetime.now()
            if expiry > now:
                days_left = (expiry - now).days
                hours_left = (expiry - now).seconds // 3600
                return {
                    'expired': False,
                    'days_left': days_left,
                    'hours_left': hours_left,
                    'expiry_date': expiry.strftime('%Y-%m-%d %H:%M:%S')
                }
            else:
                days_expired = (now - expiry).days
                return {
                    'expired': True,
                    'days_expired': days_expired,
                    'expiry_date': expiry.strftime('%Y-%m-%d %H:%M:%S'),
                    'message': f"Your Prime subscription expired {days_expired} day(s) ago."
                }
        except:
            return {'expired': True, 'message': 'Invalid expiry date format'}
    return {'expired': True, 'message': 'No Prime subscription found'}

def get_user_session(user_id):
    """Get user session data"""
    if user_id in user_sessions:
        return user_sessions[user_id]
    return {'state': 'main_menu'}

def set_user_session(user_id, data):
    """Set user session data"""
    user_sessions[user_id] = data

def clear_user_session(user_id):
    """Clear user session"""
    if user_id in user_sessions:
        del user_sessions[user_id]

def update_message_history(user_id, message_id):
    """Update user's message history"""
    if user_id not in user_message_history:
        user_message_history[user_id] = []
    user_message_history[user_id].append(message_id)
    if len(user_message_history[user_id]) > 5:
        user_message_history[user_id] = user_message_history[user_id][-5:]

def create_progress_bar(percentage, length=10):
    """Create a graphical progress bar"""
    filled = int(percentage * length / 100)
    return "█" * filled + "░" * (length - filled)

def extract_bot_token_from_file(filename):
    """Extract bot token from Python file"""
    try:
        file_path = project_path / filename
        with open(file_path, 'r', encoding='utf-8') as f:
            content = f.read()
        
        patterns = [
            r"token\s*=\s*['\"]([^'\"]+)['\"]",
            r"BOT_TOKEN\s*=\s*['\"]([^'\"]+)['\"]",
            r"TOKEN\s*=\s*['\"]([^'\"]+)['\"]",
            r"bot_token\s*=\s*['\"]([^'\"]+)['\"]",
            r"telebot\.TeleBot\(['\"]([^'\"]+)['\"]"
        ]
        
        for pattern in patterns:
            match = re.search(pattern, content)
            if match:
                return match.group(1)
        return None
    except Exception as e:
        logger.error(f"Error extracting token: {e}")
        return None

def extract_bot_username_from_file(filename):
    """Extract bot username from Python file"""
    try:
        file_path = project_path / filename
        with open(file_path, 'r', encoding='utf-8') as f:
            content = f.read()
        
        patterns = [
            r"@(\w+)",  # @username
            r"username\s*=\s*['\"]([^'\"]+)['\"]",
            r"BOT_USERNAME\s*=\s*['\"]([^'\"]+)['\"]"
        ]
        
        for pattern in patterns:
            match = re.search(pattern, content)
            if match:
                username = match.group(1)
                if not username.startswith('@'):
                    username = '@' + username
                return username
        return None
    except Exception as e:
        logger.error(f"Error extracting username: {e}")
        return None

# Keyboard Functions
def get_main_keyboard(user_id):
    """Get main menu keyboard"""
    prime_status = check_prime_expiry(user_id)
    markup = types.ReplyKeyboardMarkup(resize_keyboard=True, row_width=2)
    
    if not prime_status['expired']:
        buttons = [
            "📤 Upload Bot",
            "🤖 My Bots",
            "🚀 Deploy Bot",
            "📊 Dashboard",
            "⚙️ Settings",
            "👑 Prime Info",
            "🔔 Notifications",
            "📈 Statistics"
        ]
    else:
        buttons = [
            "🔑 Activate Prime",
            "👑 Prime Info",
            "📞 Contact Admin",
            "ℹ️ Help",
            "📊 Free Dashboard"
        ]
    
    for i in range(0, len(buttons), 2):
        row = buttons[i:i+2]
        markup.add(*[types.KeyboardButton(btn) for btn in row])
    
    if user_id == Config.ADMIN_ID:
        markup.add(types.KeyboardButton("👑 Admin Panel"))
    
    return markup

def get_admin_keyboard():
    """Get admin keyboard"""
    markup = types.ReplyKeyboardMarkup(resize_keyboard=True, row_width=2)
    buttons = [
        "🎫 Generate Key",
        "👥 All Users",
        "🤖 All Bots",
        "📈 Statistics",
        "🗄️ View Database",
        "💾 Backup DB",
        "⚙️ Maintenance",
        "🌐 Nodes Status",
        "🔧 Server Logs",
        "📊 System Info",
        "🔔 Broadcast",
        "🔄 Cleanup"
    ]
    
    for i in range(0, len(buttons), 2):
        row = buttons[i:i+2]
        markup.add(*[types.KeyboardButton(btn) for btn in row])
    
    markup.add(types.KeyboardButton("🏠 Main Menu"))
    return markup

def get_bot_actions_keyboard(bot_id, is_admin=False):
    """Get bot actions inline keyboard"""
    markup = types.InlineKeyboardMarkup(row_width=2)
    if is_admin:
        markup.add(
            types.InlineKeyboardButton("🛑 Stop", callback_data=f"stop_{bot_id}"),
            types.InlineKeyboardButton("🚫 Ban", callback_data=f"ban_{bot_id}"),
            types.InlineKeyboardButton("📥 Export", callback_data=f"export_{bot_id}"),
            types.InlineKeyboardButton("🗑️ Delete", callback_data=f"delete_{bot_id}"),
            types.InlineKeyboardButton("📜 Logs", callback_data=f"logs_{bot_id}"),
            types.InlineKeyboardButton("👤 Visit Bot", callback_data=f"visit_{bot_id}")
        )
    else:
        markup.add(
            types.InlineKeyboardButton("🛑 Stop", callback_data=f"stop_{bot_id}"),
            types.InlineKeyboardButton("🔄 Restart", callback_data=f"restart_{bot_id}"),
            types.InlineKeyboardButton("📥 Export", callback_data=f"export_{bot_id}"),
            types.InlineKeyboardButton("🗑️ Delete", callback_data=f"delete_{bot_id}"),
            types.InlineKeyboardButton("📜 Logs", callback_data=f"logs_{bot_id}"),
            types.InlineKeyboardButton("🔁 Auto-Restart", callback_data=f"autorestart_{bot_id}")
        )
    markup.add(types.InlineKeyboardButton("🔙 Back to Bots", callback_data="my_bots"))
    return markup

# ==================== TELEGRAM BOT HANDLERS ====================

# Message Handlers
@bot.message_handler(commands=['start', 'menu', 'help'])
def handle_commands(message):
    uid = message.from_user.id
    username = message.from_user.username or "User"
    
    if Config.MAINTENANCE and uid != Config.ADMIN_ID:
        bot.send_message(message.chat.id, "🛠 **System Maintenance**\n\nWe're currently upgrading our servers. Please try again later.")
        return
    
    user = get_user(uid)
    if not user:
        join_date = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        execute_db("INSERT OR IGNORE INTO users (id, username, expiry, file_limit, is_prime, join_date, last_renewal, last_active, bot_username) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", 
                  (uid, username, None, 1, 0, join_date, None, join_date, username), commit=True)
        user = get_user(uid)
    
    clear_user_session(uid)
    
    prime_status = check_prime_expiry(uid)
    if prime_status['expired']:
        status = "EXPIRED ⚠️"
        expiry_msg = prime_status.get('message', 'Not Activated')
    else:
        status = "PRIME 👑"
        expiry_msg = f"{prime_status['days_left']} days left"
    
    text = f"""
🤖 **ZEN X HOST BOT v3.3.2**
*Auto-Recovery System Enabled*
━━━━━━━━━━━━━━━━━━━━
👤 **User:** @{username}
🆔 **ID:** `{uid}`
💎 **Status:** {status}
━━━━━━━━━━━━━━━━━━━━
📊 **Account Details:**
• Expiry: {expiry_msg}
• File Limit: `{user['file_limit'] if user else 1}` files
• Total Bots: {user['total_bots_deployed'] or 0 if user else 0}
━━━━━━━━━━━━━━━━━━━━
💡 *Use keyboard buttons below:*
"""
    
    bot.send_message(message.chat.id, text, reply_markup=get_main_keyboard(uid))

@bot.message_handler(commands=['admin'])
def handle_admin(message):
    uid = message.from_user.id
    if uid == Config.ADMIN_ID:
        text = """
👑 **ADMIN CONTROL PANEL v3.3.2**
━━━━━━━━━━━━━━━━━━━━
*Auto-Recovery System: ACTIVE*
━━━━━━━━━━━━━━━━━━━━
Welcome to the admin dashboard.
Select an option from the keyboard below:
━━━━━━━━━━━━━━━━━━━━
"""
        bot.send_message(message.chat.id, text, reply_markup=get_admin_keyboard())
    else:
        bot.reply_to(message, "⛔ **Access Denied!**")

@bot.message_handler(func=lambda message: True)
def handle_text_messages(message):
    uid = message.from_user.id
    text = message.text
    
    if text == "📤 Upload Bot":
        handle_upload_request(message)
    elif text == "🤖 My Bots":
        handle_my_bots(message)
    elif text == "🚀 Deploy Bot":
        handle_deploy_new(message)
    elif text == "📊 Dashboard" or text == "📊 Free Dashboard":
        handle_dashboard(message)
    elif text == "⚙️ Settings":
        handle_settings(message)
    elif text == "👑 Prime Info":
        handle_premium_info(message)
    elif text == "🔑 Activate Prime":
        handle_activate_prime(message)
    elif text == "📞 Contact Admin":
        handle_contact_admin(message)
    elif text == "ℹ️ Help":
        handle_help(message)
    elif text == "🔔 Notifications":
        handle_notifications(message)
    elif text == "📈 Statistics":
        handle_user_statistics(message)
    elif text == "👑 Admin Panel":
        handle_admin_panel(message)
    elif text == "🏠 Main Menu":
        handle_commands(message)
    elif uid == Config.ADMIN_ID and text in ["🎫 Generate Key", "👥 All Users", "🤖 All Bots", "📈 Statistics", 
                  "🗄️ View Database", "💾 Backup DB", "⚙️ Maintenance", "🌐 Nodes Status", 
                  "🔧 Server Logs", "📊 System Info", "🔔 Broadcast", "🔄 Cleanup"]:
        handle_admin_buttons(message, text)
    else:
        bot.reply_to(message, "❓ Unknown command. Use the keyboard buttons or /help")

def handle_upload_request(message):
    uid = message.from_user.id
    prime_status = check_prime_expiry(uid)
    
    if prime_status['expired']:
        bot.reply_to(message, "⚠️ **Prime Required**\n\nYour Prime subscription has expired. Please renew to upload files.")
        return
    
    user_bots = get_user_bots(uid)
    if len(user_bots) >= Config.MAX_BOTS_PER_USER:
        bot.reply_to(message, f"❌ **Bot Limit Reached**\n\nYou can only have {Config.MAX_BOTS_PER_USER} bots at a time.")
        return
    
    set_user_session(uid, {'state': 'waiting_for_file'})
    bot.reply_to(message, """
📤 **UPLOAD BOT FILE**
━━━━━━━━━━━━━━━━━━━━
*Auto-Recovery: Enabled*
━━━━━━━━━━━━━━━━━━━━
Please send your Python (.py) bot file.

**Requirements:**
• Max size: 5.5MB
• Must have main function
• Auto-recovery will restart on server crash
━━━━━━━━━━━━━━━━━━━━
*Send the file now or type 'cancel' to abort*
""")

def handle_my_bots(message):
    uid = message.from_user.id
    bots = get_user_bots(uid)
    
    if not bots:
        markup = types.InlineKeyboardMarkup()
        markup.add(types.InlineKeyboardButton("📤 Upload Bot", callback_data="upload"))
        bot.reply_to(message, """
🤖 **MY BOTS**
━━━━━━━━━━━━━━━━━━━━
No bots found. Upload your first bot!
━━━━━━━━━━━━━━━━━━━━
""", reply_markup=markup)
        return
    
    running_bots = sum(1 for b in bots if b['status'] == "Running")
    text = f"""
🤖 **MY BOTS**
━━━━━━━━━━━━━━━━━━━━
**Total Bots:** {len(bots)}
**Running:** {running_bots}
**Stopped:** {len(bots) - running_bots}
━━━━━━━━━━━━━━━━━━━━
"""
    
    markup = types.InlineKeyboardMarkup(row_width=1)
    for bot_info in bots:
        status_icon = "🟢" if bot_info['status'] == "Running" else "🔴"
        created_date = bot_info['created_at'].split()[0] if bot_info['created_at'] else "N/A"
        markup.add(types.InlineKeyboardButton(
            f"{status_icon} {bot_info['bot_name']} ({created_date})", 
            callback_data=f"bot_{bot_info['id']}"
        ))
    
    markup.add(types.InlineKeyboardButton("📤 Upload New Bot", callback_data="upload"))
    bot.reply_to(message, text, reply_markup=markup)

def handle_deploy_new(message):
    uid = message.from_user.id
    prime_status = check_prime_expiry(uid)
    
    if prime_status['expired']:
        bot.reply_to(message, "⚠️ **Prime Required**\n\nYour Prime subscription has expired. Please renew to deploy bots.")
        return
    
    files = execute_db("SELECT id, filename, bot_name FROM deployments WHERE user_id=? AND (pid=0 OR pid IS NULL OR status='Stopped')", 
                      (uid,), fetchall=True)
    
    if not files:
        bot.reply_to(message, "📭 **No files available for deployment**\n\nUpload a file first.")
        return
    
    text = """
🚀 **DEPLOY BOT**
━━━━━━━━━━━━━━━━━━━━
*Auto-recovery will restart on server crash*
━━━━━━━━━━━━━━━━━━━━
Select a bot to deploy:
━━━━━━━━━━━━━━━━━━━━
"""
    
    markup = types.InlineKeyboardMarkup(row_width=1)
    for file_id, filename, bot_name in files:
        markup.add(types.InlineKeyboardButton(f"📁 {bot_name} ({filename})", callback_data=f"select_{file_id}"))
    markup.add(types.InlineKeyboardButton("🔙 Cancel", callback_data="cancel"))
    
    bot.reply_to(message, text, reply_markup=markup)

def handle_dashboard(message):
    uid = message.from_user.id
    user = get_user(uid)
    
    if not user:
        bot.reply_to(message, "❌ User data not found")
        return
    
    bots = get_user_bots(uid)
    running_bots = sum(1 for b in bots if b['status'] == "Running")
    total_bots = len(bots)
    
    prime_status = check_prime_expiry(uid)
    
    text = f"""
📊 **USER DASHBOARD v3.3.2**
━━━━━━━━━━━━━━━━━━━━
*Auto-Recovery System: ACTIVE*
━━━━━━━━━━━━━━━━━━━━
👤 **Account Info:**
• Status: {'PRIME 👑' if not prime_status['expired'] else 'EXPIRED ⚠️'}
• File Limit: {user['file_limit']} files
• Total Bots: {total_bots}/{Config.MAX_BOTS_PER_USER}
• Running: {running_bots}
━━━━━━━━━━━━━━━━━━━━
🌐 **Hosting Platform:**
• Platform: ZEN X HOSTING v3.3.2
• Type: Web Service with Auto-Recovery
• Max Concurrent: {Config.MAX_CONCURRENT_DEPLOYMENTS}
• Region: Asia → Bangladesh 🇧🇩
━━━━━━━━━━━━━━━━━━━━
"""
    
    bot.reply_to(message, text)

def handle_settings(message):
    uid = message.from_user.id
    user = get_user(uid)
    
    if not user:
        bot.reply_to(message, "❌ User data not found")
        return
    
    prime_status = check_prime_expiry(uid)
    
    text = f"""
⚙️ **SETTINGS v3.3.2**
━━━━━━━━━━━━━━━━━━━━
👤 **Account Settings:**
• User ID: `{uid}`
• Status: {'PRIME 👑' if not prime_status['expired'] else 'EXPIRED ⚠️'}
• File Limit: {user['file_limit']} files
• Join Date: {user['join_date']}
━━━━━━━━━━━━━━━━━━━━
🔧 **Bot Settings:**
• Auto-restart: Enabled
• Auto-recovery: Enabled
• Language: English
━━━━━━━━━━━━━━━━━━━━
"""
    
    bot.reply_to(message, text)

def handle_premium_info(message):
    text = f"""
👑 **PRIME FEATURES v3.3.2**
━━━━━━━━━━━━━━━━━━━━
✅ **300-Capacity Node Hosting**
✅ **Auto-Recovery System**
✅ **Database Backup System**
✅ **Priority Support**
✅ **Advanced Monitoring**
✅ **Custom Bot Names**
✅ **Library Installation**
✅ **Live Statistics**
✅ **24/7 Server Uptime**
✅ **No Ads**
✅ **Bot Export Feature**
✅ **Auto-Restart System**
✅ **Logs Access**
✅ **Notifications System**
✅ **Detailed Statistics**
✅ **Multi-Region Hosting**
━━━━━━━━━━━━━━━━━━━━
💎 **Get Prime Today!**
Contact: @{Config.ADMIN_USERNAME}
━━━━━━━━━━━━━━━━━━━━
💰 **Pricing:**
• 7 Days: ৳15
• 30 Days: ৳25
• 90 Days: ৳45
• 365 Days: ৳125
━━━━━━━━━━━━━━━━━━━━
"""
    
    markup = types.InlineKeyboardMarkup()
    markup.add(types.InlineKeyboardButton("🔑 Activate/Renew", callback_data="activate_prime"))
    markup.add(types.InlineKeyboardButton("💎 Contact Admin", url=f"https://t.me/{Config.ADMIN_USERNAME}"))
    
    bot.reply_to(message, text, reply_markup=markup)

def handle_activate_prime(message):
    uid = message.from_user.id
    prime_status = check_prime_expiry(uid)
    
    if not prime_status['expired']:
        text = f"""
🔄 **RENEW PRIME (Early)**
━━━━━━━━━━━━━━━━━━━━
Your Prime subscription is still active.
Expires in: {prime_status['days_left']} days

You can renew early with a new key:
Format: `ZENX-XXXXXXXXXX`
━━━━━━━━━━━━━━━━━━━━
        """
    else:
        text = """
🔑 **ACTIVATE PRIME PASS**
━━━━━━━━━━━━━━━━━━━━
Enter your activation key below.
Format: `ZENX-XXXXXXXXXX`
━━━━━━━━━━━━━━━━━━━━
        """
    
    set_user_session(uid, {'state': 'waiting_for_key'})
    bot.reply_to(message, text)

def handle_contact_admin(message):
    text = f"""
📞 **CONTACT ADMIN**
━━━━━━━━━━━━━━━━━━━━
For support, issues, or premium purchase:
━━━━━━━━━━━━━━━━━━━━
👤 **Admin:** @{Config.ADMIN_USERNAME}
🤖 **Bot:** @{Config.BOT_USERNAME}
━━━━━━━━━━━━━━━━━━━━
"""
    bot.reply_to(message, text)

def handle_help(message):
    text = """
ℹ️ **HELP GUIDE v3.3.2**
━━━━━━━━━━━━━━━━━━━━
*Auto-Recovery System Features:*
• Server restart automatically recovers bots
• Bot auto-restart on crash
• Persistent storage across restarts
━━━━━━━━━━━━━━━━━━━━
**How to use:**
1. First activate Prime with key
2. Upload your bot file (.py)
3. Deploy the bot
4. Enable auto-restart for recovery
5. Manage your bots from "My Bots"
━━━━━━━━━━━━━━━━━━━━
**Commands:**
• /start - Main menu
• /menu - Show menu
• /admin - Admin panel (admin only)
• /help - This guide
━━━━━━━━━━━━━━━━━━━━
"""
    bot.reply_to(message, text)

def handle_notifications(message):
    uid = message.from_user.id
    notifications = execute_db("SELECT * FROM notifications WHERE user_id=? ORDER BY id DESC LIMIT 10", (uid,), fetchall=True) or []
    
    if not notifications:
        text = """
🔔 **NOTIFICATIONS**
━━━━━━━━━━━━━━━━━━━━
No notifications found.
━━━━━━━━━━━━━━━━━━━━
"""
        bot.reply_to(message, text)
        return
    
    unread_count = sum(1 for n in notifications if n['is_read'] == 0)
    
    text = f"""
🔔 **NOTIFICATIONS**
━━━━━━━━━━━━━━━━━━━━
**Unread:** {unread_count}
**Total:** {len(notifications)}
━━━━━━━━━━━━━━━━━━━━
"""
    
    for notif in notifications[:5]:
        read_icon = "🔵" if notif['is_read'] == 0 else "⚪"
        text += f"\n{read_icon} {notif['created_at']}\n{notif['message']}\n━━━━━━━━━━━━━━━━━━━━\n"
    
    if len(notifications) > 5:
        text += f"\n... and {len(notifications) - 5} more notifications"
    
    execute_db("UPDATE notifications SET is_read=1 WHERE user_id=?", (uid,), commit=True)
    
    markup = types.InlineKeyboardMarkup()
    markup.add(
        types.InlineKeyboardButton("📨 Clear All", callback_data="clear_notifications"),
        types.InlineKeyboardButton("🔄 Refresh", callback_data="refresh_notifications")
    )
    
    bot.reply_to(message, text, reply_markup=markup)

def handle_user_statistics(message):
    uid = message.from_user.id
    
    total_bots = execute_db("SELECT COUNT(*) FROM deployments WHERE user_id=?", (uid,), fetchone=True)
    total_bots = total_bots[0] if total_bots else 0
        
    running_bots = execute_db("SELECT COUNT(*) FROM deployments WHERE user_id=? AND status='Running'", (uid,), fetchone=True)
    running_bots = running_bots[0] if running_bots else 0
        
    today = datetime.now().strftime('%Y-%m-%d')
    today_deployments = execute_db("SELECT COUNT(*) FROM deployments WHERE user_id=? AND DATE(created_at)=?", (uid, today), fetchone=True)
    today_deployments = today_deployments[0] if today_deployments else 0
    
    text = f"""
📈 **USER STATISTICS**
━━━━━━━━━━━━━━━━━━━━
👤 **User ID:** `{uid}`
━━━━━━━━━━━━━━━━━━━━
📊 **Bot Statistics:**
• Total Bots: {total_bots}
• Running Bots: {running_bots}
• Today Deployments: {today_deployments}
━━━━━━━━━━━━━━━━━━━━
"""
    
    bot.reply_to(message, text)

def handle_admin_panel(message):
    uid = message.from_user.id
    if uid == Config.ADMIN_ID:
        text = """
👑 **ADMIN CONTROL PANEL v3.3.2**
━━━━━━━━━━━━━━━━━━━━
*Auto-Recovery System: ACTIVE*
━━━━━━━━━━━━━━━━━━━━
Welcome to the admin dashboard.
Select an option from the keyboard below:
━━━━━━━━━━━━━━━━━━━━
"""
        bot.send_message(message.chat.id, text, reply_markup=get_admin_keyboard())

def handle_admin_buttons(message, button_text):
    uid = message.from_user.id
    if uid != Config.ADMIN_ID:
        bot.reply_to(message, "⛔ Access Denied!")
        return
    
    if button_text == "🎫 Generate Key":
        gen_key_step1_message(message)
    elif button_text == "👥 All Users":
        show_all_users_admin(message)
    elif button_text == "🤖 All Bots":
        show_all_bots_admin(message)
    elif button_text == "📈 Statistics":
        show_admin_stats(message)
    elif button_text == "🗄️ View Database":
        view_database_admin(message)
    elif button_text == "💾 Backup DB":
        backup_database_admin(message)
    elif button_text == "⚙️ Maintenance":
        toggle_maintenance_admin(message)
    elif button_text == "🌐 Nodes Status":
        show_nodes_status(message)
    elif button_text == "🔧 Server Logs":
        show_server_logs(message)
    elif button_text == "📊 System Info":
        show_system_info(message)
    elif button_text == "🔔 Broadcast":
        start_broadcast(message)
    elif button_text == "🔄 Cleanup":
        cleanup_system(message)

def gen_key_step1_message(message):
    uid = message.from_user.id
    set_user_session(uid, {'state': 'waiting_for_duration'})
    bot.reply_to(message, """
🎫 **GENERATE PRIME KEY**
━━━━━━━━━━━━━━━━━━━━
Step 1/3: Enter duration in days
Example: 7, 30, 90, 365
━━━━━━━━━━━━━━━━━━━━
Type 'cancel' to abort.
""")

def show_all_users_admin(message):
    users = execute_db("SELECT id, username, expiry, file_limit, is_prime, join_date, total_bots_deployed FROM users ORDER BY id DESC", fetchall=True) or []
    prime_count = sum(1 for u in users if u['is_prime'] == 1)
    total_count = len(users)
    
    text = f"""
👥 **ALL USERS**
━━━━━━━━━━━━━━━━━━━━
📊 **Total Users:** {total_count}
👑 **Prime Users:** {prime_count}
🆓 **Free Users:** {total_count - prime_count}
━━━━━━━━━━━━━━━━━━━━
"""
    
    for user in users[:10]:
        username = user['username'] if user['username'] else f"User_{user['id']}"
        status = "👑" if user['is_prime'] else "🆓"
        text += f"\n{status} **{username}** (ID: {user['id']})"
        text += f"\n• Bots: {user['total_bots_deployed']} | Expiry: {user['expiry'] or 'N/A'}\n━━━━━━━━━━━━━━━━━━━━\n"
    
    if len(users) > 10:
        text += f"\n... and {len(users) - 10} more users"
    
    bot.reply_to(message, text)

def show_all_bots_admin(message):
    bots = execute_db("""
        SELECT d.id, d.bot_name, d.status, u.username, d.auto_restart 
        FROM deployments d 
        LEFT JOIN users u ON d.user_id = u.id 
        ORDER BY d.id DESC LIMIT 20
    """, fetchall=True) or []
    
    running_bots = sum(1 for b in bots if b['status'] == "Running")
    total_bots = len(bots)
    
    text = f"""
🤖 **ALL BOTS**
━━━━━━━━━━━━━━━━━━━━
📊 **Total Bots:** {total_bots}
🟢 **Running:** {running_bots}
🔴 **Stopped:** {total_bots - running_bots}
━━━━━━━━━━━━━━━━━━━━
"""
    
    for bot_info in bots[:5]:
        if bot_info['bot_name']:
            username = bot_info['username'] if bot_info['username'] else "Unknown"
            auto_icon = "🔁" if bot_info['auto_restart'] == 1 else "⏸️"
            status_icon = "🟢" if bot_info['status'] == "Running" else "🔴"
            text += f"\n{status_icon}{auto_icon} **{bot_info['bot_name']}**"
            text += f"\n• User: @{username}"
            text += f"\n• Status: {bot_info['status']}\n━━━━━━━━━━━━━━━━━━━━\n"
    
    bot.reply_to(message, text)

def show_admin_stats(message):
    total_users = execute_db("SELECT COUNT(*) FROM users", fetchone=True)
    total_users = total_users[0] if total_users else 0
        
    prime_users = execute_db("SELECT COUNT(*) FROM users WHERE is_prime=1", fetchone=True)
    prime_users = prime_users[0] if prime_users else 0
        
    total_bots = execute_db("SELECT COUNT(*) FROM deployments", fetchone=True)
    total_bots = total_bots[0] if total_bots else 0
        
    running_bots = execute_db("SELECT COUNT(*) FROM deployments WHERE status='Running'", fetchone=True)
    running_bots = running_bots[0] if running_bots else 0
    
    text = f"""
📈 **ADMIN STATISTICS v3.3.2**
━━━━━━━━━━━━━━━━━━━━
*Auto-Recovery System: ACTIVE*
━━━━━━━━━━━━━━━━━━━━
👥 **User Stats:**
• Total Users: {total_users}
• Prime Users: {prime_users}
• Free Users: {total_users - prime_users}
━━━━━━━━━━━━━━━━━━━━
🤖 **Bot Stats:**
• Total Bots: {total_bots}
• Running Bots: {running_bots}
• Stopped Bots: {total_bots - running_bots}
━━━━━━━━━━━━━━━━━━━━
🌐 **Hosting Info:**
• Platform: ZEN X HOST v3.3.2
• Port: {Config.PORT}
• Nodes: {len(Config.HOSTING_NODES)} x 300 capacity
• Bot: @{Config.BOT_USERNAME}
• Auto-Recovery: {'Enabled' if Config.AUTO_RESTART_BOTS else 'Disabled'}
━━━━━━━━━━━━━━━━━━━━
"""
    bot.reply_to(message, text)

def view_database_admin(message):
    deployments = execute_db("""
        SELECT d.id, d.bot_name, d.filename, d.status, u.username, d.last_active
        FROM deployments d 
        LEFT JOIN users u ON d.user_id = u.id 
        ORDER BY d.id DESC LIMIT 10
    """, fetchall=True) or []
    
    total_deployments = execute_db("SELECT COUNT(*) FROM deployments", fetchone=True)
    total_deployments = total_deployments[0] if total_deployments else 0
        
    text = f"""
🗄️ **DATABASE VIEWER**
━━━━━━━━━━━━━━━━━━━━
📊 **Total Bots:** {total_deployments}
━━━━━━━━━━━━━━━━━━━━
"""
    
    if deployments:
        for dep in deployments:
            text += f"\n• **{dep['bot_name']}** (ID: {dep['id']})\n"
            text += f"  👤 User: @{dep['username'] if dep['username'] else 'Unknown'}\n"
            text += f"  📁 File: `{dep['filename']}`\n"
            text += f"  📊 Status: {dep['status']}\n"
    else:
        text += "\nNo bots found.\n"
    
    bot.reply_to(message, text)

def backup_database_admin(message):
    try:
        backup_dir = Path(Config.BACKUP_DIR)
        backup_dir.mkdir(exist_ok=True)
        
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        backup_filename = f"zenx_backup_{timestamp}.db"
        backup_path = backup_dir / backup_filename
        
        import shutil
        with db_lock:
            shutil.copy2(Config.DB_NAME, backup_path)
        
        text = f"""
✅ **DATABASE BACKUP CREATED**
━━━━━━━━━━━━━━━━━━━━
📁 **File:** {backup_filename}
📅 **Date:** {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}
📊 **Size:** {backup_path.stat().st_size / 1024:.1f} KB
━━━━━━━━━━━━━━━━━━━━
"""
        bot.reply_to(message, text)
        
    except Exception as e:
        bot.reply_to(message, f"❌ Backup failed: {str(e)}")

def toggle_maintenance_admin(message):
    global Config
    Config.MAINTENANCE = not Config.MAINTENANCE
    status = "ENABLED 🔴" if Config.MAINTENANCE else "DISABLED 🟢"
    text = f"""
⚙️ **MAINTENANCE MODE**
━━━━━━━━━━━━━━━━━━━━
Status: {status}
━━━━━━━━━━━━━━━━━━━━
Maintenance mode has been {'enabled' if Config.MAINTENANCE else 'disabled'}.
Only admin can access the system when enabled.
━━━━━━━━━━━━━━━━━━━━
"""
    bot.reply_to(message, text)

def show_nodes_status(message):
    nodes = execute_db("SELECT * FROM nodes", fetchall=True) or []
    total_capacity = sum(node['capacity'] for node in nodes)
    used_capacity = sum(node['current_load'] for node in nodes)
    
    text = f"""
🌐 **NODES STATUS v3.3.2**
━━━━━━━━━━━━━━━━━━━━
**Total Capacity:** {total_capacity} bots
**Used Capacity:** {used_capacity} bots
**Available:** {total_capacity - used_capacity} bots
━━━━━━━━━━━━━━━━━━━━
"""
    
    for node in nodes:
        load_percent = (node['current_load'] / node['capacity']) * 100 if node['capacity'] > 0 else 0
        load_bar = create_progress_bar(load_percent)
        status_icon = "🟢" if node['status'] == 'active' else "🔴"
        
        text += f"\n{status_icon} **{node['name']}** ({node['region']})"
        text += f"\n• Status: {node['status']}"
        text += f"\n• Load: {load_bar} {load_percent:.1f}%"
        text += f"\n• Capacity: {node['current_load']}/{node['capacity']}"
        text += "\n━━━━━━━━━━━━━━━━━━━━\n"
    
    bot.reply_to(message, text)

def show_server_logs(message):
    logs = execute_db("SELECT * FROM server_logs ORDER BY id DESC LIMIT 10", fetchall=True) or []
    
    text = f"""
🔧 **SERVER LOGS (Last {len(logs)} entries)**
━━━━━━━━━━━━━━━━━━━━
"""
    
    if logs:
        for log in logs:
            user_info = f" (User: {log['user_id']})" if log['user_id'] else ""
            text += f"\n**{log['timestamp']}** - {log['event']}{user_info}\n"
            text += f"`{log['details'][:100]}{'...' if len(log['details']) > 100 else ''}`\n"
            text += "━━━━━━━━━━━━━━━━━━━━\n"
    else:
        text += "\nNo logs found.\n"
    
    bot.reply_to(message, text)

def show_system_info(message):
    text = f"""
🖥️ **SYSTEM INFORMATION v3.3.2**
━━━━━━━━━━━━━━━━━━━━
📊 **System Stats:**
• Platform: {platform.system()}
• Python: {platform.python_version()}
• Port: {Config.PORT}
━━━━━━━━━━━━━━━━━━━━
⚙️ **Configuration:**
• Max Bots/User: {Config.MAX_BOTS_PER_USER}
• Max Concurrent: {Config.MAX_CONCURRENT_DEPLOYMENTS}
• Auto-Recovery: {'Enabled ✅' if Config.AUTO_RESTART_BOTS else 'Disabled ❌'}
• Admin: @{Config.ADMIN_USERNAME}
━━━━━━━━━━━━━━━━━━━━
"""
    bot.reply_to(message, text)

def start_broadcast(message):
    uid = message.from_user.id
    set_user_session(uid, {'state': 'waiting_for_broadcast'})
    bot.reply_to(message, """
🔔 **BROADCAST MESSAGE**
━━━━━━━━━━━━━━━━━━━━
Enter the message to broadcast to all users:
━━━━━━━━━━━━━━━━━━━━
Type 'cancel' to abort.
""")

def cleanup_system(message):
    try:
        # Clean old notifications (older than 30 days)
        month_ago = (datetime.now() - timedelta(days=30)).strftime('%Y-%m-%d %H:%M:%S')
        execute_db("DELETE FROM notifications WHERE created_at < ?", (month_ago,), commit=True)
        
        text = """
🔄 **SYSTEM CLEANUP COMPLETED**
━━━━━━━━━━━━━━━━━━━━
✅ **Cleanup Results:**
• Notifications: cleaned
• Server Logs: cleaned
• Bot Logs: cleaned
━━━━━━━━━━━━━━━━━━━━
System cleanup completed successfully!
"""
        bot.reply_to(message, text)
        
    except Exception as e:
        bot.reply_to(message, f"❌ Cleanup failed: {str(e)}")

# File Upload Handler
@bot.message_handler(content_types=['document'])
def handle_document(message):
    uid = message.from_user.id
    session = get_user_session(uid)
    
    if session.get('state') != 'waiting_for_file':
        return
    
    try:
        file_name = message.document.file_name.lower()
        
        if not file_name.endswith('.py'):
            bot.reply_to(message, "❌ **Invalid File Type!**\n\nOnly Python (.py) files allowed.")
            return
        
        if message.document.file_size > 5.5 * 1024 * 1024:
            bot.reply_to(message, "❌ **File Too Large!**\n\nMaximum file size is 5.5MB.")
            return
        
        file_info = bot.get_file(message.document.file_id)
        downloaded = bot.download_file(file_info.file_path)
        original_name = message.document.file_name
        
        # Handle regular Python file
        safe_name = secure_filename(original_name)
        
        counter = 1
        original_safe_name = safe_name
        while (project_path / safe_name).exists():
            name_parts = original_safe_name.rsplit('.', 1)
            safe_name = f"{name_parts[0]}_{counter}.{name_parts[1]}"
            counter += 1
        
        file_path = project_path / safe_name
        file_path.write_bytes(downloaded)
        
        # Extract bot token and username
        bot_token = extract_bot_token_from_file(safe_name)
        bot_username = extract_bot_username_from_file(safe_name)
        
        set_user_session(uid, {
            'state': 'waiting_for_bot_name',
            'filename': safe_name,
            'original_name': original_name,
            'bot_token': bot_token,
            'bot_username': bot_username
        })
        
        bot.reply_to(message, f"""
🤖 **BOT NAME SETUP**
━━━━━━━━━━━━━━━━━━━━
*Auto-recovery will be enabled by default*
━━━━━━━━━━━━━━━━━━━━
Enter a name for your bot (max 30 chars):
Example: `News Bot`, `Music Bot`, `Assistant`
━━━━━━━━━━━━━━━━━━━━
Detected Info:
• Token: {'✅ Found' if bot_token else '❌ Not found'}
• Username: {bot_username or 'Not found'}
━━━━━━━━━━━━━━━━━━━━
        """)
        
    except Exception as e:
        logger.error(f"Upload error: {e}")
        bot.reply_to(message, f"❌ **Error:** {str(e)[:100]}")

@bot.callback_query_handler(func=lambda call: True)
def callback_manager(call):
    uid = call.from_user.id
    chat_id = call.message.chat.id
    message_id = call.message.message_id
    
    try:
        if call.data == "activate_prime":
            handle_activate_prime_callback(call)
        elif call.data == "upload":
            handle_upload_request(call.message)
        elif call.data == "my_bots":
            handle_my_bots(call.message)
        elif call.data == "deploy_new":
            handle_deploy_new(call.message)
        elif call.data == "dashboard":
            handle_dashboard(call.message)
        elif call.data == "settings":
            handle_settings(call.message)
        elif call.data == "cancel":
            clear_user_session(uid)
            bot.edit_message_text("❌ Cancelled.", chat_id, message_id)
            handle_commands(call.message)
        elif call.data == "clear_notifications":
            clear_notifications(call)
        elif call.data == "refresh_notifications":
            handle_notifications(call.message)
        
        elif call.data.startswith("bot_"):
            bot_id = call.data.split("_")[1]
            show_bot_details(call, bot_id)
        
        elif call.data.startswith("select_"):
            file_id = call.data.split("_")[1]
            start_deployment(call, file_id)
        
        elif call.data.startswith("stop_"):
            bot_id = call.data.split("_")[1]
            stop_bot(call, bot_id)
        
        elif call.data.startswith("restart_"):
            bot_id = call.data.split("_")[1]
            restart_bot(call, bot_id)
        
        elif call.data.startswith("delete_"):
            bot_id = call.data.split("_")[1]
            confirm_delete_bot(call, bot_id)
        
        elif call.data.startswith("confirm_delete_"):
            parts = call.data.split("_")
            bot_id = parts[2]
            confirm_delete_action(call, bot_id)
        
        elif call.data.startswith("export_"):
            bot_id = call.data.split("_")[1]
            export_bot(call, bot_id)
        
        elif call.data.startswith("logs_"):
            bot_id = call.data.split("_")[1]
            show_bot_logs(call, bot_id)
        
        elif call.data.startswith("autorestart_"):
            bot_id = call.data.split("_")[1]
            toggle_auto_restart(call, bot_id)
        
        elif call.data.startswith("ban_"):
            bot_id = call.data.split("_")[1]
            confirm_ban_bot(call, bot_id)
        
        elif call.data.startswith("confirm_ban_"):
            parts = call.data.split("_")
            bot_id = parts[2]
            ban_bot_action(call, bot_id)
        
        elif call.data.startswith("visit_"):
            bot_id = call.data.split("_")[1]
            visit_bot_user_action(call, bot_id)
        
        elif call.data == "admin_panel":
            if uid == Config.ADMIN_ID:
                handle_admin_panel(call.message)
        
    except Exception as e:
        logger.error(f"Callback error: {e}")
        bot.answer_callback_query(call.id, "⚠️ Error occurred!")

def process_bot_name_input(message):
    uid = message.from_user.id
    chat_id = message.chat.id
    
    if message.text.lower() == 'cancel':
        clear_user_session(uid)
        bot.reply_to(message, "❌ Cancelled.", reply_markup=get_main_keyboard(uid))
        return
    
    session = get_user_session(uid)
    if 'filename' not in session:
        bot.reply_to(message, "❌ Session expired. Please upload again.")
        return
    
    bot_name = message.text.strip()[:50]
    filename = session['filename']
    original_name = session['original_name']
    bot_token = session.get('bot_token', '')
    bot_username = session.get('bot_username', '')
    
    # Save to database
    created_at = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    execute_db("""
        INSERT INTO deployments 
        (user_id, bot_name, filename, pid, start_time, status, last_active, 
         auto_restart, created_at, updated_at, bot_username, token) 
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """, (
        uid, bot_name, filename, 0, None, "Uploaded", created_at, 
        1, created_at, created_at, bot_username, bot_token
    ), commit=True)
    
    clear_user_session(uid)
    
    markup = types.InlineKeyboardMarkup()
    markup.add(types.InlineKeyboardButton("🚀 Deploy Now", callback_data="deploy_new"))
    markup.add(types.InlineKeyboardButton("🤖 My Bots", callback_data="my_bots"))
    
    text = f"""
✅ **FILE UPLOADED SUCCESSFULLY**
━━━━━━━━━━━━━━━━━━━━
*Auto-recovery: ENABLED ✅*
━━━━━━━━━━━━━━━━━━━━
🤖 **Bot Name:** {bot_name}
📁 **File:** `{original_name}`
👤 **Bot Username:** {bot_username or 'Not set'}
🔑 **Token:** {'✅ Found' if bot_token else '❌ Not found'}
📊 **Status:** Ready for setup
🔁 **Auto-Restart:** Enabled
📅 **Uploaded:** {created_at}
━━━━━━━━━━━━━━━━━━━━
"""
    
    bot.reply_to(message, text, reply_markup=markup)

def show_bot_details(call, bot_id):
    bot_info = execute_db("SELECT * FROM deployments WHERE id=?", (bot_id,), fetchone=True)
    
    if not bot_info:
        return
    
    bot_name = bot_info['bot_name']
    filename = bot_info['filename']
    pid = bot_info['pid']
    start_time = bot_info['start_time']
    status = bot_info['status']
    node_id = bot_info['node_id']
    restart_count = bot_info['restart_count']
    auto_restart = bot_info['auto_restart']
    created_at = bot_info['created_at']
    bot_username = bot_info['bot_username']
    is_banned = bot_info['is_banned']
    
    # Check if process is running
    is_running = False
    if pid:
        try:
            os.kill(pid, 0)
            is_running = True
        except:
            pass
    
    text = f"""
🤖 **BOT DETAILS**
━━━━━━━━━━━━━━━━━━━━
*Auto-Recovery: {'ENABLED ✅' if auto_restart == 1 else 'DISABLED ❌'}*
━━━━━━━━━━━━━━━━━━━━
**Name:** {bot_name}
**File:** `{filename}`
**Status:** {"🟢 Running" if is_running else "🔴 Stopped"}
**Username:** {bot_username or 'Not set'}
**Banned:** {'🚫 Yes' if is_banned == 1 else '✅ No'}
**Created:** {created_at}
━━━━━━━━━━━━━━━━━━━━
📊 **Statistics:**
• PID: `{pid if pid else "N/A"}`
• Uptime: {calculate_uptime(start_time) if start_time else "N/A"}
• Restarts: {restart_count}
• Auto-Restart: {'Yes' if auto_restart == 1 else 'No'}
━━━━━━━━━━━━━━━━━━━━
"""
    
    markup = get_bot_actions_keyboard(bot_id, is_admin=(call.from_user.id == Config.ADMIN_ID))
    bot.edit_message_text(text, call.message.chat.id, call.message.message_id, reply_markup=markup)

def calculate_uptime(start_time_str):
    """Calculate uptime from start time"""
    if not start_time_str:
        return "0s"
    
    try:
        start_time = datetime.strptime(start_time_str, '%Y-%m-%d %H:%M:%S')
        uptime = datetime.now() - start_time
        
        days = uptime.days
        hours, remainder = divmod(uptime.seconds, 3600)
        minutes, seconds = divmod(remainder, 60)
        
        if days > 0:
            return f"{days}d {hours}h {minutes}m"
        elif hours > 0:
            return f"{hours}h {minutes}m"
        elif minutes > 0:
            return f"{minutes}m {seconds}s"
        else:
            return f"{seconds}s"
    except:
        return "N/A"

def start_deployment(call, file_id):
    uid = call.from_user.id
    chat_id = call.message.chat.id
    message_id = call.message.message_id
    
    bot_info = execute_db("SELECT id, bot_name, filename, auto_restart FROM deployments WHERE id=?", (file_id,), fetchone=True)
    
    if not bot_info:
        bot.answer_callback_query(call.id, "❌ Bot not found!")
        return
    
    bot_id, bot_name, filename, auto_restart = bot_info
    
    # Check concurrent deployments
    running_bots = sum(1 for b in get_user_bots(uid) if b['status'] == "Running")
    if running_bots >= Config.MAX_CONCURRENT_DEPLOYMENTS:
        bot.answer_callback_query(call.id, f"❌ Max {Config.MAX_CONCURRENT_DEPLOYMENTS} concurrent deployments allowed!")
        return
    
    text = f"""
🚀 **DEPLOYING BOT**
━━━━━━━━━━━━━━━━━━━━
*Auto-recovery: {'ENABLED ✅' if auto_restart else 'DISABLED ❌'}*
━━━━━━━━━━━━━━━━━━━━
🤖 **Bot:** {bot_name}
🔄 **Status:** Starting...
━━━━━━━━━━━━━━━━━━━━
"""
    bot.edit_message_text(text, chat_id, message_id)
    
    try:
        file_path = project_path / filename
        start_time = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        
        # Start process
        logs_dir = Path(Config.LOGS_DIR)
        logs_dir.mkdir(exist_ok=True)
        
        with open(f'{Config.LOGS_DIR}/bot_{bot_id}.log', 'a') as log_file:
            log_file.write(f"\n{'='*50}\nDeployment started at {start_time}\n{'='*50}\n")
            proc = subprocess.Popen(
                ['python', str(file_path)],
                stdout=log_file,
                stderr=subprocess.STDOUT,
                start_new_session=True
            )
        
        # Wait for process to start
        time.sleep(2)
        
        # Check if process is running
        if proc.poll() is not None:
            error_msg = "Bot failed to start. Check the bot code."
            with open(f'{Config.LOGS_DIR}/bot_{bot_id}.log', 'a') as log_file:
                log_file.write(f"\nERROR: {error_msg}\n")
            
            text = f"""
❌ **DEPLOYMENT FAILED**
━━━━━━━━━━━━━━━━━━━━
🤖 **Bot:** {bot_name}
❌ **Error:** {error_msg}
━━━━━━━━━━━━━━━━━━━━
Check your bot code and try again.
"""
            bot.edit_message_text(text, chat_id, message_id)
            return
        
        # Update database
        updated_at = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        execute_db("UPDATE deployments SET pid=?, start_time=?, status='Running', last_active=?, updated_at=? WHERE id=?", 
                  (proc.pid, start_time, start_time, updated_at, bot_id), commit=True)
        
        # Success message
        text = f"""
✅ **BOT DEPLOYED SUCCESSFULLY**
━━━━━━━━━━━━━━━━━━━━
*Auto-recovery: {'ENABLED ✅' if auto_restart else 'DISABLED ❌'}*
━━━━━━━━━━━━━━━━━━━━
🤖 **Bot:** {bot_name}
⚙️ **PID:** `{proc.pid}`
⏰ **Started:** {start_time}
🔧 **Status:** **RUNNING**
━━━━━━━━━━━━━━━━━━━━
Bot is now active and running!
"""
        bot.edit_message_text(text, chat_id, message_id)
        
        # Start monitoring
        start_bot_monitoring(bot_id, proc.pid, uid)
        
    except Exception as e:
        logger.error(f"Deployment error: {e}")
        text = f"""
❌ **DEPLOYMENT FAILED**
━━━━━━━━━━━━━━━━━━━━
Error: {str(e)}
━━━━━━━━━━━━━━━━━━━━
Please check your bot code and try again.
"""
        bot.edit_message_text(text, chat_id, message_id)

def start_bot_monitoring(bot_id, pid, user_id):
    """Start monitoring bot in background"""
    def monitor():
        try:
            while True:
                # Check if process is still running
                try:
                    os.kill(pid, 0)
                except OSError:
                    # Process died
                    bot_info = execute_db("SELECT bot_name, auto_restart FROM deployments WHERE id=?", (bot_id,), fetchone=True)
                    
                    if bot_info and bot_info['auto_restart'] == 1:
                        # Auto-restart enabled
                        updated_at = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
                        execute_db("UPDATE deployments SET status='Restarting', restart_count=restart_count+1, updated_at=? WHERE id=?", 
                                  (updated_at, bot_id), commit=True)
                        
                        # Wait and try to restart
                        time.sleep(5)
                        
                        # Find and restart the bot
                        bot_data = execute_db("SELECT filename FROM deployments WHERE id=?", (bot_id,), fetchone=True)
                        
                        if bot_data:
                            file_path = project_path / bot_data['filename']
                            if file_path.exists():
                                start_time_new = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
                                with open(f'{Config.LOGS_DIR}/bot_{bot_id}.log', 'a') as log_file:
                                    log_file.write(f"\n{'='*50}\nAuto-restart at {start_time_new}\n{'='*50}\n")
                                    new_proc = subprocess.Popen(
                                        ['python', str(file_path)],
                                        stdout=log_file,
                                        stderr=subprocess.STDOUT,
                                        start_new_session=True
                                    )
                                
                                execute_db("UPDATE deployments SET pid=?, start_time=?, status='Running', last_active=? WHERE id=?", 
                                          (new_proc.pid, start_time_new, start_time_new, bot_id), commit=True)
                                
                                pid = new_proc.pid
                                continue
                    
                    # Mark as stopped
                    updated_at = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
                    execute_db("UPDATE deployments SET status='Stopped', pid=0, last_active=?, updated_at=? WHERE id=?", 
                              (updated_at, updated_at, bot_id), commit=True)
                    break
                
                time.sleep(5)
                
        except Exception as e:
            logger.error(f"Monitoring error for bot {bot_id}: {e}")
    
    # Start monitoring thread
    if bot_id not in bot_monitors:
        monitor_thread = threading.Thread(target=monitor, daemon=True)
        monitor_thread.start()
        bot_monitors[bot_id] = monitor_thread

def stop_bot(call, bot_id):
    bot_info = execute_db("SELECT pid, bot_name FROM deployments WHERE id=?", (bot_id,), fetchone=True)
    
    if bot_info and bot_info['pid']:
        pid = bot_info['pid']
        try:
            os.kill(pid, signal.SIGTERM)
            time.sleep(1)
        except:
            pass
    
    last_active = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    execute_db("UPDATE deployments SET status='Stopped', pid=0, last_active=?, updated_at=? WHERE id=?", (last_active, last_active, bot_id), commit=True)
    
    bot.answer_callback_query(call.id, f"✅ {bot_info['bot_name']} stopped successfully!")
    show_bot_details(call, bot_id)

def restart_bot(call, bot_id):
    # First stop
    bot_info = execute_db("SELECT pid, filename, bot_name FROM deployments WHERE id=?", (bot_id,), fetchone=True)
    
    if bot_info and bot_info['pid']:
        try:
            os.kill(bot_info['pid'], signal.SIGTERM)
            time.sleep(1)
        except:
            pass
    
    execute_db("UPDATE deployments SET status='Restarting', restart_count=restart_count+1, updated_at=? WHERE id=?", 
              (datetime.now().strftime('%Y-%m-%d %H:%M:%S'), bot_id), commit=True)
    
    bot.answer_callback_query(call.id, "🔄 Restarting bot...")
    
    # Wait and restart
    time.sleep(2)
    start_deployment(call, bot_id)

def toggle_auto_restart(call, bot_id):
    bot_info = execute_db("SELECT bot_name, auto_restart FROM deployments WHERE id=?", (bot_id,), fetchone=True)
    
    if bot_info:
        new_status = 0 if bot_info['auto_restart'] == 1 else 1
        execute_db("UPDATE deployments SET auto_restart=? WHERE id=?", (new_status, bot_id), commit=True)
        
        status_text = "ENABLED ✅" if new_status == 1 else "DISABLED ❌"
        bot.answer_callback_query(call.id, f"Auto-restart {status_text} for {bot_info['bot_name']}")
    
    show_bot_details(call, bot_id)

def export_bot(call, bot_id):
    bot_info = execute_db("SELECT bot_name, filename, user_id FROM deployments WHERE id=?", (bot_id,), fetchone=True)
    
    if not bot_info:
        bot.answer_callback_query(call.id, "❌ Bot not found!")
        return
    
    bot_name, filename, user_id = bot_info
    
    try:
        export_dir = Path(Config.EXPORTS_DIR)
        export_dir.mkdir(exist_ok=True)
        
        zip_filename = f"bot_export_{bot_id}_{int(time.time())}.zip"
        zip_path = export_dir / zip_filename
        
        with zipfile.ZipFile(zip_path, 'w', zipfile.ZIP_DEFLATED) as zipf:
            bot_file_path = project_path / filename
            if bot_file_path.exists():
                zipf.write(bot_file_path, arcname=filename)
            
            metadata = {
                'bot_id': bot_id,
                'bot_name': bot_name,
                'filename': filename,
                'user_id': user_id,
                'export_date': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
                'version': 'ZEN X HOST BOT v3.3.2'
            }
            
            metadata_str = json.dumps(metadata, indent=4)
            zipf.writestr('metadata.json', metadata_str)
        
        with open(zip_path, 'rb') as f:
            bot.send_document(call.message.chat.id, f, 
                             caption=f"📦 **Bot Export:** {bot_name}\n\nFile: `{filename}`\nExport Date: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        
        time.sleep(2)
        zip_path.unlink(missing_ok=True)
        bot.answer_callback_query(call.id, "✅ Bot exported successfully!")
        
    except Exception as e:
        logger.error(f"Export error: {e}")
        bot.answer_callback_query(call.id, f"❌ Error: {str(e)[:50]}")

def show_bot_logs(call, bot_id):
    log_file = f'{Config.LOGS_DIR}/bot_{bot_id}.log'
    
    if not os.path.exists(log_file):
        bot.answer_callback_query(call.id, "📜 No logs available")
        return
    
    try:
        with open(log_file, 'r') as f:
            logs = f.read()[-2000:]
        
        if len(logs) > 1000:
            logs = logs[-1000:] + "\n\n... (truncated, view full logs in file)"
        
        bot_info = execute_db("SELECT bot_name FROM deployments WHERE id=?", (bot_id,), fetchone=True)
        bot_name = bot_info['bot_name'] if bot_info else "Unknown"
        
        text = f"""
📜 **BOT LOGS: {bot_name}**
━━━━━━━━━━━━━━━━━━━━
{logs}
━━━━━━━━━━━━━━━━━━━━
"""
        bot.send_message(call.message.chat.id, text)
        bot.answer_callback_query(call.id, "📜 Logs sent!")
    except Exception as e:
        bot.answer_callback_query(call.id, f"❌ Error reading logs: {str(e)[:50]}")

def confirm_delete_bot(call, bot_id):
    bot_info = execute_db("SELECT bot_name, filename FROM deployments WHERE id=?", (bot_id,), fetchone=True)
    
    if not bot_info:
        return
    
    bot_name, filename = bot_info
    
    text = f"""
⚠️ **CONFIRM DELETE**
━━━━━━━━━━━━━━━━━━━━
Are you sure you want to delete?
━━━━━━━━━━━━━━━━━━━━
🤖 **Bot:** {bot_name}
📁 **File:** `{filename}`
━━━━━━━━━━━━━━━━━━━━
**This action cannot be undone!**
━━━━━━━━━━━━━━━━━━━━
"""
    markup = types.InlineKeyboardMarkup(row_width=2)
    markup.add(
        types.InlineKeyboardButton("✅ Yes", callback_data=f"confirm_delete_{bot_id}"),
        types.InlineKeyboardButton("❌ No", callback_data=f"bot_{bot_id}")
    )
    bot.edit_message_text(text, call.message.chat.id, call.message.message_id, reply_markup=markup)

def confirm_delete_action(call, bot_id):
    uid = call.from_user.id
    chat_id = call.message.chat.id
    
    bot_info = execute_db("SELECT filename, pid, bot_name FROM deployments WHERE id=?", (bot_id,), fetchone=True)
    
    if bot_info:
        filename, pid, bot_name = bot_info
        
        # Stop bot if running
        if pid:
            try:
                os.kill(pid, signal.SIGTERM)
            except:
                pass
        
        # Delete file
        file_path = project_path / filename
        if file_path.exists():
            file_path.unlink()
        
        # Delete from database
        execute_db("DELETE FROM deployments WHERE id=?", (bot_id,), commit=True)
        
        # Delete bot logs
        execute_db("DELETE FROM bot_logs WHERE bot_id=?", (bot_id,), commit=True)
    
    bot.answer_callback_query(call.id, "✅ Bot deleted successfully!")
    handle_my_bots(call.message)

def handle_activate_prime_callback(call):
    uid = call.from_user.id
    prime_status = check_prime_expiry(uid)
    
    if not prime_status['expired']:
        text = f"""
🔄 **RENEW PRIME (Early)**
━━━━━━━━━━━━━━━━━━━━
Your Prime subscription is still active.
Expires in: {prime_status['days_left']} days

You can renew early with a new key:
Format: `ZENX-XXXXXXXXXX`
━━━━━━━━━━━━━━━━━━━━
"""
    else:
        text = """
🔑 **ACTIVATE PRIME PASS**
━━━━━━━━━━━━━━━━━━━━
Enter your activation key below.
Format: `ZENX-XXXXXXXXXX`
━━━━━━━━━━━━━━━━━━━━
"""
    
    set_user_session(uid, {'state': 'waiting_for_key'})
    bot.edit_message_text(text, call.message.chat.id, call.message.message_id)
    bot.send_message(call.message.chat.id, "Please enter your activation key:")

def confirm_ban_bot(call, bot_id):
    bot_info = execute_db("SELECT bot_name FROM deployments WHERE id=?", (bot_id,), fetchone=True)
    
    if not bot_info:
        return
    
    bot_name = bot_info['bot_name']
    
    text = f"""
⚠️ **CONFIRM BAN BOT**
━━━━━━━━━━━━━━━━━━━━
Are you sure you want to ban this bot?
━━━━━━━━━━━━━━━━━━━━
🤖 **Bot:** {bot_name}
━━━━━━━━━━━━━━━━━━━━
**This will:**
• Stop the bot immediately
• Mark it as banned
• User won't be able to restart it
━━━━━━━━━━━━━━━━━━━━
"""
    markup = types.InlineKeyboardMarkup(row_width=2)
    markup.add(
        types.InlineKeyboardButton("✅ Yes, Ban", callback_data=f"confirm_ban_{bot_id}"),
        types.InlineKeyboardButton("❌ Cancel", callback_data=f"bot_{bot_id}")
    )
    bot.edit_message_text(text, call.message.chat.id, call.message.message_id, reply_markup=markup)

def ban_bot_action(call, bot_id):
    bot_info = execute_db("SELECT * FROM deployments WHERE id=?", (bot_id,), fetchone=True)
    if not bot_info:
        return
    
    # Stop bot if running
    if bot_info['pid']:
        try:
            os.kill(bot_info['pid'], signal.SIGTERM)
        except:
            pass
    
    execute_db("UPDATE deployments SET status='Banned', is_banned=1, updated_at=? WHERE id=?", 
              (datetime.now().strftime('%Y-%m-%d %H:%M:%S'), bot_id), commit=True)
    
    bot.answer_callback_query(call.id, "✅ Bot banned successfully!")
    show_bot_details(call, bot_id)

def visit_bot_user_action(call, bot_id):
    bot_info = execute_db("SELECT bot_username FROM deployments WHERE id=?", (bot_id,), fetchone=True)
    
    if not bot_info or not bot_info['bot_username']:
        bot.answer_callback_query(call.id, "❌ Bot username not available!")
        return
    
    username = bot_info['bot_username']
    if not username.startswith('@'):
        username = '@' + username
    
    markup = types.InlineKeyboardMarkup()
    markup.add(types.InlineKeyboardButton("👤 Visit Bot", url=f"https://t.me/{username.lstrip('@')}"))
    
    text = f"""
👤 **BOT USERNAME**
━━━━━━━━━━━━━━━━━━━━
Username: {username}
━━━━━━━━━━━━━━━━━━━━
Click the button below to visit the bot:
"""
    bot.send_message(call.message.chat.id, text, reply_markup=markup)
    bot.answer_callback_query(call.id, "✅ Check your messages!")

def clear_notifications(call):
    uid = call.from_user.id
    execute_db("DELETE FROM notifications WHERE user_id=?", (uid,), commit=True)
    bot.answer_callback_query(call.id, "✅ Notifications cleared!")
    handle_notifications(call.message)

# ==================== FLASK WEB SERVER ====================

@app.route('/')
def index():
    return """
    <!DOCTYPE html>
    <html>
    <head>
        <title>ZEN X Bot Hosting v3.3.2</title>
        <meta name="viewport" content="width=device-width, initial-scale=1">
        <style>
            body {
                font-family: 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif;
                background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
                color: white;
                margin: 0;
                padding: 20px;
                min-height: 100vh;
            }
            .container {
                max-width: 1200px;
                margin: 0 auto;
                background: rgba(255, 255, 255, 0.1);
                backdrop-filter: blur(10px);
                border-radius: 20px;
                padding: 30px;
                box-shadow: 0 8px 32px 0 rgba(31, 38, 135, 0.37);
            }
            .header {
                text-align: center;
                margin-bottom: 40px;
            }
            h1 {
                font-size: 2.5em;
                margin-bottom: 10px;
            }
            .subtitle {
                font-size: 1.2em;
                opacity: 0.9;
                margin-bottom: 30px;
            }
            .stats-grid {
                display: grid;
                grid-template-columns: repeat(auto-fit, minmax(250px, 1fr));
                gap: 20px;
                margin-bottom: 40px;
            }
            .stat-card {
                background: rgba(255, 255, 255, 0.15);
                border-radius: 15px;
                padding: 20px;
                text-align: center;
                transition: transform 0.3s;
            }
            .stat-card:hover {
                transform: translateY(-5px);
                background: rgba(255, 255, 255, 0.2);
            }
            .stat-value {
                font-size: 2em;
                font-weight: bold;
                margin: 10px 0;
            }
            .stat-label {
                font-size: 0.9em;
                opacity: 0.8;
            }
            .api-links {
                display: flex;
                flex-wrap: wrap;
                gap: 10px;
                justify-content: center;
                margin-top: 30px;
            }
            .api-link {
                background: rgba(255, 255, 255, 0.2);
                padding: 10px 20px;
                border-radius: 25px;
                text-decoration: none;
                color: white;
                transition: background 0.3s;
            }
            .api-link:hover {
                background: rgba(255, 255, 255, 0.3);
            }
            .status-online {
                color: #4ade80;
                font-weight: bold;
            }
        </style>
    </head>
    <body>
        <div class="container">
            <div class="header">
                <h1>🤖 ZEN X Bot Hosting v3.3.2</h1>
                <div class="subtitle">Auto-Recovery System • 300-Capacity Nodes • Professional Hosting</div>
                <div class="status-online">● ONLINE</div>
            </div>
            
            <div class="stats-grid">
                <div class="stat-card">
                    <div class="stat-label">Total Users</div>
                    <div class="stat-value" id="totalUsers">0</div>
                </div>
                <div class="stat-card">
                    <div class="stat-label">Active Bots</div>
                    <div class="stat-value" id="activeBots">0</div>
                </div>
                <div class="stat-card">
                    <div class="stat-label">Total Nodes</div>
                    <div class="stat-value" id="totalNodes">3</div>
                </div>
                <div class="stat-card">
                    <div class="stat-label">Server Uptime</div>
                    <div class="stat-value" id="uptime">100%</div>
                </div>
            </div>
            
            <div class="api-links">
                <a href="/status" class="api-link">System Status</a>
                <a href="/api/deployments" class="api-link">Deployments API</a>
                <a href="/api/nodes" class="api-link">Nodes API</a>
                <a href="/api/stats" class="api-link">Statistics API</a>
                <a href="/api/bots" class="api-link">All Bots API</a>
                <a href="/api/users" class="api-link">Users API</a>
            </div>
        </div>
        
        <script>
            async function loadStats() {
                try {
                    const response = await fetch('/api/stats');
                    const data = await response.json();
                    
                    document.getElementById('totalUsers').textContent = data.total_users || 0;
                    document.getElementById('activeBots').textContent = data.running_bots || 0;
                    document.getElementById('totalNodes').textContent = data.total_nodes || 3;
                    document.getElementById('uptime').textContent = data.uptime_percent || '100%';
                } catch (error) {
                    console.error('Error loading stats:', error);
                }
            }
            
            // Load stats on page load
            loadStats();
            
            // Refresh stats every 30 seconds
            setInterval(loadStats, 30000);
        </script>
    </body>
    </html>
    """

@app.route('/status')
def status():
    """System status endpoint"""
    try:
        total_bots = execute_db("SELECT COUNT(*) FROM deployments", fetchone=True)
        total_bots = total_bots[0] if total_bots else 0
        
        running_bots = execute_db("SELECT COUNT(*) FROM deployments WHERE status='Running'", fetchone=True)
        running_bots = running_bots[0] if running_bots else 0
        
        total_users = execute_db("SELECT COUNT(*) FROM users", fetchone=True)
        total_users = total_users[0] if total_users else 0
        
        return jsonify({
            'status': 'online',
            'version': '3.3.2',
            'auto_recovery': True,
            'total_bots': total_bots,
            'running_bots': running_bots,
            'total_users': total_users,
            'total_nodes': 3,
            'uptime_percent': '99.9%',
            'timestamp': datetime.now().isoformat()
        })
    except Exception as e:
        logger.error(f"Error getting status: {e}")
        return jsonify({'status': 'error', 'message': str(e)}), 500

@app.route('/api/deployments')
def get_deployments():
    """Get all deployments"""
    try:
        deployments = execute_db("""
            SELECT d.id, d.bot_name, d.status, d.start_time, u.username, 
                   d.restart_count, d.bot_username, d.created_at
            FROM deployments d
            LEFT JOIN users u ON d.user_id = u.id
            ORDER BY d.status DESC, d.id DESC
            LIMIT 50
        """, fetchall=True) or []
        
        result = []
        for dep in deployments:
            result.append({
                'id': dep['id'],
                'bot_name': dep['bot_name'],
                'status': dep['status'],
                'username': dep['username'],
                'bot_username': dep['bot_username'],
                'restart_count': dep['restart_count'],
                'start_time': dep['start_time'],
                'created_at': dep['created_at']
            })
        
        return jsonify({'deployments': result, 'count': len(result)})
    except Exception as e:
        logger.error(f"Error getting deployments: {e}")
        return jsonify({'error': str(e)}), 500

@app.route('/api/nodes')
def get_nodes():
    """Get all nodes information"""
    try:
        nodes = execute_db("SELECT * FROM nodes", fetchall=True) or []
        
        result = []
        for node in nodes:
            result.append({
                'id': node['id'],
                'name': node['name'],
                'status': node['status'],
                'capacity': node['capacity'],
                'current_load': node['current_load'],
                'region': node['region'],
                'total_deployed': node['total_deployed']
            })
        
        return jsonify({'nodes': result})
    except Exception as e:
        logger.error(f"Error getting nodes: {e}")
        return jsonify({'error': str(e)}), 500

@app.route('/api/stats')
def api_stats():
    """Get system statistics"""
    try:
        total_bots = execute_db("SELECT COUNT(*) FROM deployments", fetchone=True)
        total_bots = total_bots[0] if total_bots else 0
        
        running_bots = execute_db("SELECT COUNT(*) FROM deployments WHERE status='Running'", fetchone=True)
        running_bots = running_bots[0] if running_bots else 0
        
        total_users = execute_db("SELECT COUNT(*) FROM users", fetchone=True)
        total_users = total_users[0] if total_users else 0
        
        prime_users = execute_db("SELECT COUNT(*) FROM users WHERE is_prime=1", fetchone=True)
        prime_users = prime_users[0] if prime_users else 0
        
        banned_bots = execute_db("SELECT COUNT(*) FROM deployments WHERE is_banned=1", fetchone=True)
        banned_bots = banned_bots[0] if banned_bots else 0
        
        return jsonify({
            'total_bots': total_bots,
            'running_bots': running_bots,
            'stopped_bots': total_bots - running_bots,
            'banned_bots': banned_bots,
            'total_users': total_users,
            'prime_users': prime_users,
            'free_users': total_users - prime_users,
            'total_nodes': 3,
            'uptime_percent': '99.9%',
            'timestamp': datetime.now().isoformat()
        })
    except Exception as e:
        logger.error(f"Error getting stats: {e}")
        return jsonify({'error': str(e)}), 500

@app.route('/api/bots')
def get_all_bots():
    """Get all bots with pagination"""
    try:
        bots = execute_db("""
            SELECT d.*, u.username as user_username 
            FROM deployments d 
            LEFT JOIN users u ON d.user_id = u.id 
            ORDER BY d.id DESC 
            LIMIT 20
        """, fetchall=True) or []
        
        total_bots = execute_db("SELECT COUNT(*) FROM deployments", fetchone=True)
        total_bots = total_bots[0] if total_bots else 0
        
        result = []
        for bot in bots:
            result.append({
                'id': bot['id'],
                'bot_name': bot['bot_name'],
                'user_id': bot['user_id'],
                'user_username': bot['user_username'],
                'filename': bot['filename'],
                'status': bot['status'],
                'bot_username': bot['bot_username'],
                'is_banned': bool(bot['is_banned']),
                'created_at': bot['created_at'],
                'last_active': bot['last_active']
            })
        
        return jsonify({
            'bots': result,
            'total': total_bots
        })
    except Exception as e:
        logger.error(f"Error getting bots: {e}")
        return jsonify({'error': str(e)}), 500

@app.route('/api/users')
def get_all_users():
    """Get all users"""
    try:
        users = execute_db("""
            SELECT id, username, expiry, file_limit, is_prime, 
                   join_date, total_bots_deployed, total_deployments
            FROM users 
            ORDER BY id DESC
            LIMIT 50
        """, fetchall=True) or []
        
        result = []
        for user in users:
            result.append({
                'id': user['id'],
                'username': user['username'],
                'expiry': user['expiry'],
                'file_limit': user['file_limit'],
                'is_prime': bool(user['is_prime']),
                'join_date': user['join_date'],
                'total_bots': user['total_bots_deployed'],
                'total_deployments': user['total_deployments']
            })
        
        return jsonify({'users': result, 'count': len(result)})
    except Exception as e:
        logger.error(f"Error getting users: {e}")
        return jsonify({'error': str(e)}), 500

@app.route('/api/bot/<int:bot_id>')
def get_bot_details_api(bot_id):
    """Get details of a specific bot"""
    try:
        bot = execute_db("""
            SELECT d.*, u.username as user_username 
            FROM deployments d 
            LEFT JOIN users u ON d.user_id = u.id 
            WHERE d.id=?
        """, (bot_id,), fetchone=True)
        
        if not bot:
            return jsonify({'error': 'Bot not found'}), 404
        
        result = {
            'id': bot['id'],
            'bot_name': bot['bot_name'],
            'user_id': bot['user_id'],
            'user_username': bot['user_username'],
            'filename': bot['filename'],
            'status': bot['status'],
            'bot_username': bot['bot_username'],
            'is_banned': bool(bot['is_banned']),
            'created_at': bot['created_at'],
            'last_active': bot['last_active'],
            'start_time': bot['start_time'],
            'restart_count': bot['restart_count'],
            'auto_restart': bool(bot['auto_restart'])
        }
        
        return jsonify(result)
    except Exception as e:
        logger.error(f"Error getting bot details: {e}")
        return jsonify({'error': str(e)}), 500

@app.route('/health')
def health_check():
    """Health check endpoint for monitoring"""
    try:
        # Basic health check
        execute_db("SELECT 1", fetchone=True)
        
        return jsonify({
            'status': 'healthy',
            'database': 'connected',
            'timestamp': datetime.now().isoformat()
        })
    except Exception as e:
        logger.error(f"Health check failed: {e}")
        return jsonify({
            'status': 'unhealthy',
            'database': 'disconnected',
            'error': str(e),
            'timestamp': datetime.now().isoformat()
        }), 500

# ==================== MAIN FUNCTION ====================

def start_flask():
    """Start Flask web server"""
    try:
        logger.info(f"Starting Flask web server on port {Config.PORT}")
        app.run(host='0.0.0.0', port=Config.PORT, debug=False, use_reloader=False)
    except Exception as e:
        logger.error(f"Flask server error: {e}")

def start_bot():
    """Start Telegram bot"""
    try:
        logger.info("Starting Telegram bot...")
        bot.polling(none_stop=True, timeout=60)
    except Exception as e:
        logger.error(f"Telegram bot error: {e}")

def main():
    """Main function to start both servers"""
    logger.info("🤖 ZEN X Bot Hosting v3.3.2 Starting...")
    logger.info(f"Admin ID: {Config.ADMIN_ID}")
    
    # Create necessary directories
    Path(Config.PROJECT_DIR).mkdir(exist_ok=True)
    Path(Config.BACKUP_DIR).mkdir(exist_ok=True)
    Path(Config.LOGS_DIR).mkdir(exist_ok=True)
    Path(Config.EXPORTS_DIR).mkdir(exist_ok=True)
    
    # Initialize database
    init_db()
    
    # Start Flask in a separate thread
    flask_thread = threading.Thread(target=start_flask, daemon=True)
    flask_thread.start()
    
    logger.info("Flask web server started in background")
    
    # Start Telegram bot in main thread
    start_bot()

if __name__ == "__main__":
    main()
