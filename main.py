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
    MAX_BOTS_PER_USER = 10
    MAX_CONCURRENT_DEPLOYMENTS = 5
    AUTO_RESTART_BOTS = True
    BACKUP_INTERVAL = 3600
    BOT_TIMEOUT = 300
    MAX_LOG_SIZE = 10000
    CREDITS_PER_BOT_PURCHASE = 10
    TEMPLATE_CATEGORIES = ['Echo', 'Admin', 'Group Manager', 'Channel Manager', 'Game', 'Utility', 'Entertainment']
    
    # Premium hosting nodes
    HOSTING_NODES = [
        {"name": "Asia-1", "status": "active", "capacity": 500, "region": "Asia", "load": 0},
        {"name": "Europe-1", "status": "active", "capacity": 500, "region": "Europe", "load": 0},
        {"name": "USA-1", "status": "active", "capacity": 500, "region": "USA", "load": 0},
        {"name": "Premium-1", "status": "active", "capacity": 200, "region": "Global", "load": 0}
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
executor = ThreadPoolExecutor(max_workers=10)

# User session management
user_sessions = {}
user_message_history = {}
bot_monitors = {}
bot_commands = {}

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

# Initialize database with new tables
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
                     total_deployments INTEGER DEFAULT 0, last_active TEXT, bot_username TEXT,
                     credits INTEGER DEFAULT 0, banned INTEGER DEFAULT 0)''')
        
        c.execute('''CREATE TABLE IF NOT EXISTS keys 
                    (key TEXT PRIMARY KEY, duration_days INTEGER, file_limit INTEGER, created_date TEXT, 
                     used_by TEXT, used_date TEXT, is_used INTEGER DEFAULT 0)''')
        
        c.execute('''CREATE TABLE IF NOT EXISTS deployments 
                    (id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER, bot_name TEXT, 
                     filename TEXT, pid INTEGER, start_time TEXT, status TEXT, 
                     cpu_usage REAL, ram_usage REAL, last_active TEXT, node_id INTEGER,
                     logs TEXT, restart_count INTEGER DEFAULT 0, auto_restart INTEGER DEFAULT 1,
                     created_at TEXT, updated_at TEXT, bot_username TEXT, is_banned INTEGER DEFAULT 0,
                     token TEXT, metadata TEXT, category TEXT, template_id INTEGER, for_sale INTEGER DEFAULT 0,
                     price_credits INTEGER DEFAULT 0, views INTEGER DEFAULT 0, purchases INTEGER DEFAULT 0)''')
        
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
        
        # New tables for marketplace and templates
        c.execute('''CREATE TABLE IF NOT EXISTS bot_templates
                    (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT, description TEXT,
                     category TEXT, code TEXT, creator_id INTEGER, price_credits INTEGER DEFAULT 0,
                     downloads INTEGER DEFAULT 0, rating REAL DEFAULT 0.0, created_at TEXT,
                     updated_at TEXT, is_featured INTEGER DEFAULT 0, tags TEXT)''')
        
        c.execute('''CREATE TABLE IF NOT EXISTS marketplace_sales
                    (id INTEGER PRIMARY KEY AUTOINCREMENT, bot_id INTEGER, seller_id INTEGER,
                     buyer_id INTEGER, price_credits INTEGER, sold_at TEXT, rating INTEGER,
                     review TEXT)''')
        
        c.execute('''CREATE TABLE IF NOT EXISTS user_orders
                    (id INTEGER PRIMARY KEY AUTOINCREMENT, user_id INTEGER, item_type TEXT,
                     item_id INTEGER, price_credits INTEGER, status TEXT, created_at TEXT,
                     completed_at TEXT)''')
        
        c.execute('''CREATE TABLE IF NOT EXISTS bot_commands
                    (id INTEGER PRIMARY KEY AUTOINCREMENT, bot_id INTEGER, command TEXT,
                     description TEXT, is_active INTEGER DEFAULT 1)''')
        
        # Check if admin exists
        c.execute("SELECT * FROM users WHERE id=?", (Config.ADMIN_ID,))
        admin_exists = c.fetchone()
        
        if not admin_exists:
            join_date = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
            expiry_date = (datetime.now() + timedelta(days=3650)).strftime('%Y-%m-%d %H:%M:%S')
            c.execute("INSERT INTO users (id, username, expiry, file_limit, is_prime, join_date, last_renewal, last_active, bot_username, credits) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", 
                     (Config.ADMIN_ID, 'admin', expiry_date, 100, 1, join_date, join_date, join_date, Config.ADMIN_USERNAME, 10000))
        
        # Check if nodes exist
        c.execute("SELECT COUNT(*) FROM nodes")
        node_count = c.fetchone()[0]
        
        if node_count == 0:
            join_date = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
            for i, node in enumerate(Config.HOSTING_NODES, 1):
                c.execute("INSERT INTO nodes (name, status, capacity, last_check, region) VALUES (?, ?, ?, ?, ?)",
                         (node['name'], node['status'], node['capacity'], join_date, node.get('region', 'Global')))
        
        # Insert default templates
        c.execute("SELECT COUNT(*) FROM bot_templates")
        template_count = c.fetchone()[0]
        
        if template_count == 0:
            default_templates = [
                ('Echo Bot', 'Simple echo bot that repeats messages', 'Echo', 
                 '''import telebot\n\nbot = telebot.TeleBot("YOUR_TOKEN_HERE")\n\n@bot.message_handler(func=lambda message: True)\ndef echo_all(message):\n    bot.reply_to(message, message.text)\n\nbot.polling()''', 
                 Config.ADMIN_ID, 0, datetime.now().strftime('%Y-%m-%d %H:%M:%S')),
                ('Group Manager', 'Basic group management bot', 'Group Manager',
                 '''import telebot\nfrom telebot import types\n\nbot = telebot.TeleBot("YOUR_TOKEN_HERE")\n\n# Add your group management code here\n@bot.message_handler(commands=["start"])\ndef start(message):\n    bot.reply_to(message, "Group Manager Bot Started!")\n\nbot.polling()''',
                 Config.ADMIN_ID, 5, datetime.now().strftime('%Y-%m-%d %H:%M:%S')),
                ('Admin Bot', 'Admin panel bot for group management', 'Admin',
                 '''import telebot\nfrom telebot import types\n\nbot = telebot.TeleBot("YOUR_TOKEN_HERE")\n\nadmins = []\n\n@bot.message_handler(commands=["admin"])\ndef admin_panel(message):\n    if message.from_user.id in admins:\n        markup = types.InlineKeyboardMarkup()\n        markup.add(types.InlineKeyboardButton("Ban User", callback_data="ban"))\n        bot.send_message(message.chat.id, "Admin Panel", reply_markup=markup)\n\nbot.polling()''',
                 Config.ADMIN_ID, 10, datetime.now().strftime('%Y-%m-%d %H:%M:%S'))
            ]
            
            for template in default_templates:
                c.execute("INSERT INTO bot_templates (name, description, category, code, creator_id, price_credits, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)", template)
        
        conn.commit()
        conn.close()
        logger.info("Database initialized successfully")
    except Exception as e:
        logger.error(f"Error initializing database: {e}")

# Helper Functions
def get_user(user_id):
    return execute_db("SELECT * FROM users WHERE id=?", (user_id,), fetchone=True)

def update_user_credits(user_id, amount):
    """Update user credits"""
    user = get_user(user_id)
    if user:
        new_credits = max(0, (user['credits'] or 0) + amount)
        execute_db("UPDATE users SET credits=? WHERE id=?", (new_credits, user_id), commit=True)
        return new_credits
    return 0

def get_user_bots(user_id):
    bots = execute_db("""
        SELECT id, bot_name, filename, pid, start_time, status, node_id, 
               restart_count, auto_restart, created_at, bot_username, is_banned,
               for_sale, price_credits, category
        FROM deployments 
        WHERE user_id=? 
        ORDER BY status DESC, id DESC
    """, (user_id,), fetchall=True)
    return bots or []

def get_bots_for_sale(limit=20):
    """Get bots available for purchase"""
    bots = execute_db("""
        SELECT d.id, d.bot_name, d.filename, d.price_credits, d.category,
               d.views, d.purchases, u.username as seller_username,
               d.created_at, d.description
        FROM deployments d
        JOIN users u ON d.user_id = u.id
        WHERE d.for_sale = 1 AND d.is_banned = 0
        ORDER BY d.created_at DESC
        LIMIT ?
    """, (limit,), fetchall=True)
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
            "📈 Statistics",
            "🛒 Marketplace",
            "📁 Templates",
            "💳 Buy Credits",
            "🔧 Bot Control"
        ]
    else:
        buttons = [
            "🔑 Activate Prime",
            "👑 Prime Info",
            "📞 Contact Admin",
            "ℹ️ Help",
            "📊 Free Dashboard",
            "🛒 Marketplace",
            "📁 Templates"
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
        "🔄 Cleanup",
        "📊 Credits Manage",
        "🛒 Market Manage",
        "📁 Template Manage"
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
            types.InlineKeyboardButton("👤 Visit", callback_data=f"visit_{bot_id}")
        )
    else:
        markup.add(
            types.InlineKeyboardButton("🛑 Stop", callback_data=f"stop_{bot_id}"),
            types.InlineKeyboardButton("🔄 Restart", callback_data=f"restart_{bot_id}"),
            types.InlineKeyboardButton("📥 Export", callback_data=f"export_{bot_id}"),
            types.InlineKeyboardButton("💲 Sell", callback_data=f"sell_{bot_id}"),
            types.InlineKeyboardButton("📜 Logs", callback_data=f"logs_{bot_id}"),
            types.InlineKeyboardButton("🔁 Auto-Restart", callback_data=f"autorestart_{bot_id}"),
            types.InlineKeyboardButton("📝 Commands", callback_data=f"commands_{bot_id}"),
            types.InlineKeyboardButton("⚡ Stats", callback_data=f"stats_{bot_id}")
        )
    markup.add(types.InlineKeyboardButton("🔙 Back", callback_data="my_bots"))
    return markup

def get_marketplace_keyboard():
    """Get marketplace keyboard"""
    markup = types.InlineKeyboardMarkup(row_width=2)
    markup.add(
        types.InlineKeyboardButton("🛒 Browse Bots", callback_data="browse_bots"),
        types.InlineKeyboardButton("💰 My Sales", callback_data="my_sales"),
        types.InlineKeyboardButton("📈 Top Sellers", callback_data="top_sellers"),
        types.InlineKeyboardButton("💎 Featured", callback_data="featured_bots")
    )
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
        execute_db("INSERT OR IGNORE INTO users (id, username, expiry, file_limit, is_prime, join_date, last_renewal, last_active, bot_username, credits) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", 
                  (uid, username, None, 1, 0, join_date, None, join_date, username, 10), commit=True)
        user = get_user(uid)
    
    clear_user_session(uid)
    
    prime_status = check_prime_expiry(uid)
    if prime_status['expired']:
        status = "FREE 🆓"
        expiry_msg = prime_status.get('message', 'Not Activated')
    else:
        status = "PRIME 👑"
        expiry_msg = f"{prime_status['days_left']} days left"
    
    text = f"""
🤖 **ZEN X HOST BOT v4.0**
*Ultimate Bot Hosting Platform*
━━━━━━━━━━━━━━━━━━━━
👤 **User:** @{username}
🆔 **ID:** `{uid}`
💎 **Status:** {status}
💰 **Credits:** {user['credits'] if user and user['credits'] else 0}
━━━━━━━━━━━━━━━━━━━━
📊 **Account Details:**
• Expiry: {expiry_msg}
• File Limit: `{user['file_limit'] if user else 1}` files
• Total Bots: {user['total_bots_deployed'] or 0 if user else 0}
━━━━━━━━━━━━━━━━━━━━
💡 *Use keyboard buttons or type commands:*
/start - Main menu
/mybots - My bots list
/deploy <bot_id> - Deploy bot
/stop <bot_id> - Stop bot
/restart <bot_id> - Restart bot
/logs <bot_id> - View logs
━━━━━━━━━━━━━━━━━━━━
"""
    
    bot.send_message(message.chat.id, text, reply_markup=get_main_keyboard(uid))

@bot.message_handler(commands=['admin'])
def handle_admin(message):
    uid = message.from_user.id
    if uid == Config.ADMIN_ID:
        text = """
👑 **ADMIN CONTROL PANEL v4.0**
━━━━━━━━━━━━━━━━━━━━
*Ultimate Management System*
━━━━━━━━━━━━━━━━━━━━
Welcome to the admin dashboard.
Select an option from the keyboard below:
━━━━━━━━━━━━━━━━━━━━
"""
        bot.send_message(message.chat.id, text, reply_markup=get_admin_keyboard())
    else:
        bot.reply_to(message, "⛔ **Access Denied!**")

@bot.message_handler(commands=['mybots'])
def handle_mybots_command(message):
    handle_my_bots(message)

@bot.message_handler(commands=['deploy'])
def handle_deploy_command(message):
    uid = message.from_user.id
    try:
        bot_id = int(message.text.split()[1])
        handle_deploy_bot_by_id(message, bot_id)
    except (IndexError, ValueError):
        bot.reply_to(message, "Usage: /deploy <bot_id>\nExample: /deploy 5")

@bot.message_handler(commands=['stop'])
def handle_stop_command(message):
    uid = message.from_user.id
    try:
        bot_id = int(message.text.split()[1])
        handle_stop_bot_by_id(message, bot_id)
    except (IndexError, ValueError):
        bot.reply_to(message, "Usage: /stop <bot_id>\nExample: /stop 5")

@bot.message_handler(commands=['restart'])
def handle_restart_command(message):
    uid = message.from_user.id
    try:
        bot_id = int(message.text.split()[1])
        handle_restart_bot_by_id(message, bot_id)
    except (IndexError, ValueError):
        bot.reply_to(message, "Usage: /restart <bot_id>\nExample: /restart 5")

@bot.message_handler(commands=['logs'])
def handle_logs_command(message):
    uid = message.from_user.id
    try:
        bot_id = int(message.text.split()[1])
        handle_logs_by_id(message, bot_id)
    except (IndexError, ValueError):
        bot.reply_to(message, "Usage: /logs <bot_id>\nExample: /logs 5")

@bot.message_handler(func=lambda message: True)
def handle_text_messages(message):
    uid = message.from_user.id
    text = message.text
    
    # Check if user is in command mode
    session = get_user_session(uid)
    if session.get('state', '').startswith('command_'):
        handle_bot_command_input(message)
        return
    
    # Main menu buttons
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
    elif text == "🛒 Marketplace":
        handle_marketplace(message)
    elif text == "📁 Templates":
        handle_templates(message)
    elif text == "💳 Buy Credits":
        handle_buy_credits(message)
    elif text == "🔧 Bot Control":
        handle_bot_control_menu(message)
    elif text == "👑 Admin Panel":
        handle_admin_panel(message)
    elif text == "🏠 Main Menu":
        handle_commands(message)
    elif uid == Config.ADMIN_ID and text in ["🎫 Generate Key", "👥 All Users", "🤖 All Bots", "📈 Statistics", 
                  "🗄️ View Database", "💾 Backup DB", "⚙️ Maintenance", "🌐 Nodes Status", 
                  "🔧 Server Logs", "📊 System Info", "🔔 Broadcast", "🔄 Cleanup",
                  "📊 Credits Manage", "🛒 Market Manage", "📁 Template Manage"]:
        handle_admin_buttons(message, text)
    else:
        # Check if it's a bot control command
        if text.lower().startswith(('start ', 'stop ', 'restart ', 'logs ', 'status ')):
            handle_bot_control_command(message)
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
        markup.add(
            types.InlineKeyboardButton("📤 Upload Bot", callback_data="upload"),
            types.InlineKeyboardButton("📁 Use Template", callback_data="use_template")
        )
        bot.reply_to(message, """
🤖 **MY BOTS**
━━━━━━━━━━━━━━━━━━━━
No bots found. Upload your first bot or use a template!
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
        sale_icon = "💰" if bot_info['for_sale'] == 1 else ""
        created_date = bot_info['created_at'].split()[0] if bot_info['created_at'] else "N/A"
        markup.add(types.InlineKeyboardButton(
            f"{status_icon}{sale_icon} {bot_info['bot_name']} ({created_date})", 
            callback_data=f"bot_{bot_info['id']}"
        ))
    
    markup.add(
        types.InlineKeyboardButton("📤 Upload New Bot", callback_data="upload"),
        types.InlineKeyboardButton("📁 Use Template", callback_data="use_template"),
        types.InlineKeyboardButton("🔄 Refresh", callback_data="my_bots")
    )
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
    
    # Get total credits earned from sales
    sales = execute_db("SELECT SUM(price_credits) as total FROM marketplace_sales WHERE seller_id=?", (uid,), fetchone=True)
    total_sales = sales['total'] if sales and sales['total'] else 0
    
    text = f"""
📊 **USER DASHBOARD v4.0**
━━━━━━━━━━━━━━━━━━━━
*Ultimate Bot Hosting Platform*
━━━━━━━━━━━━━━━━━━━━
👤 **Account Info:**
• Status: {'PRIME 👑' if not prime_status['expired'] else 'FREE 🆓'}
• Credits: {user['credits'] or 0}
• File Limit: {user['file_limit']} files
• Total Bots: {total_bots}/{Config.MAX_BOTS_PER_USER}
• Running: {running_bots}
━━━━━━━━━━━━━━━━━━━━
💰 **Earnings:**
• Total Sales: {total_sales} credits
• Available Credits: {user['credits'] or 0}
━━━━━━━━━━━━━━━━━━━━
🌐 **Hosting Platform:**
• Platform: ZEN X HOSTING v4.0
• Type: Ultimate Web Service
• Max Concurrent: {Config.MAX_CONCURRENT_DEPLOYMENTS}
• Auto-Recovery: Enabled ✅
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
⚙️ **SETTINGS v4.0**
━━━━━━━━━━━━━━━━━━━━
👤 **Account Settings:**
• User ID: `{uid}`
• Status: {'PRIME 👑' if not prime_status['expired'] else 'FREE 🆓'}
• File Limit: {user['file_limit']} files
• Join Date: {user['join_date']}
━━━━━━━━━━━━━━━━━━━━
🔧 **Bot Settings:**
• Auto-restart: Enabled
• Auto-recovery: Enabled
• Command Control: Enabled
• Marketplace: Enabled
━━━━━━━━━━━━━━━━━━━━
"""
    
    markup = types.InlineKeyboardMarkup()
    markup.add(
        types.InlineKeyboardButton("🔧 Command Settings", callback_data="command_settings"),
        types.InlineKeyboardButton("🔔 Notification Settings", callback_data="notify_settings")
    )
    
    bot.reply_to(message, text, reply_markup=markup)

def handle_premium_info(message):
    text = f"""
👑 **PRIME FEATURES v4.0**
━━━━━━━━━━━━━━━━━━━━
✅ **500-Capacity Node Hosting**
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
✅ **Marketplace Access**
✅ **Template Library**
✅ **Credit System**
✅ **Bot Commands Control**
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
    markup.add(
        types.InlineKeyboardButton("🔑 Activate/Renew", callback_data="activate_prime"),
        types.InlineKeyboardButton("💎 Contact Admin", url=f"https://t.me/{Config.ADMIN_USERNAME}")
    )
    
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
ℹ️ **HELP GUIDE v4.0**
━━━━━━━━━━━━━━━━━━━━
*Ultimate Bot Hosting Features:*
• Server restart automatically recovers bots
• Bot auto-restart on crash
• Persistent storage across restarts
• Marketplace for buying/selling bots
• Template library for quick start
━━━━━━━━━━━━━━━━━━━━
**How to use:**
1. First activate Prime with key
2. Upload your bot file (.py) or use template
3. Deploy the bot
4. Enable auto-restart for recovery
5. Manage your bots from "My Bots"
━━━━━━━━━━━━━━━━━━━━
**Text Commands:**
• `start 5` - Start bot with ID 5
• `stop 5` - Stop bot with ID 5
• `restart 5` - Restart bot with ID 5
• `logs 5` - View logs for bot ID 5
• `status 5` - Check status of bot ID 5
━━━━━━━━━━━━━━━━━━━━
**Menu Commands:**
• /start - Main menu
• /menu - Show menu
• /admin - Admin panel (admin only)
• /help - This guide
• /mybots - List your bots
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
    
    # Get sales statistics
    sales = execute_db("SELECT COUNT(*) as count, SUM(price_credits) as total FROM marketplace_sales WHERE seller_id=?", (uid,), fetchone=True)
    sales_count = sales['count'] if sales else 0
    sales_total = sales['total'] if sales and sales['total'] else 0
    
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
💰 **Marketplace Stats:**
• Total Sales: {sales_count}
• Credits Earned: {sales_total}
━━━━━━━━━━━━━━━━━━━━
"""
    
    bot.reply_to(message, text)

def handle_marketplace(message):
    uid = message.from_user.id
    user = get_user(uid)
    
    if not user:
        bot.reply_to(message, "❌ User not found")
        return
    
    text = f"""
🛒 **MARKETPLACE**
━━━━━━━━━━━━━━━━━━━━
*Buy and Sell Bots*
━━━━━━━━━━━━━━━━━━━━
💰 **Your Credits:** {user['credits'] or 0}
━━━━━━━━━━━━━━━━━━━━
**Features:**
• Browse available bots
• Sell your bots for credits
• Buy bots from other users
• Earn credits from sales
━━━━━━━━━━━━━━━━━━━━
"""
    
    markup = types.InlineKeyboardMarkup(row_width=2)
    markup.add(
        types.InlineKeyboardButton("🛒 Browse Bots", callback_data="browse_bots"),
        types.InlineKeyboardButton("💰 Sell Bot", callback_data="sell_bot_menu"),
        types.InlineKeyboardButton("📈 My Sales", callback_data="my_sales"),
        types.InlineKeyboardButton("💳 Buy Credits", callback_data="buy_credits"),
        types.InlineKeyboardButton("🏆 Top Sellers", callback_data="top_sellers"),
        types.InlineKeyboardButton("⭐ Featured", callback_data="featured_bots")
    )
    
    bot.reply_to(message, text, reply_markup=markup)

def handle_templates(message):
    uid = message.from_user.id
    
    templates = execute_db("SELECT * FROM bot_templates ORDER BY is_featured DESC, downloads DESC LIMIT 20", fetchall=True) or []
    
    if not templates:
        text = """
📁 **BOT TEMPLATES**
━━━━━━━━━━━━━━━━━━━━
No templates available yet.
━━━━━━━━━━━━━━━━━━━━
"""
        bot.reply_to(message, text)
        return
    
    text = """
📁 **BOT TEMPLATES**
━━━━━━━━━━━━━━━━━━━━
*Quick Start Templates*
━━━━━━━━━━━━━━━━━━━━
"""
    
    markup = types.InlineKeyboardMarkup(row_width=1)
    
    for template in templates[:10]:
        featured = "⭐ " if template['is_featured'] == 1 else ""
        price = f"💰 {template['price_credits']} credits" if template['price_credits'] > 0 else "FREE 🆓"
        markup.add(types.InlineKeyboardButton(
            f"{featured}{template['name']} ({price})",
            callback_data=f"view_template_{template['id']}"
        ))
    
    markup.add(
        types.InlineKeyboardButton("🔍 Search Templates", callback_data="search_templates"),
        types.InlineKeyboardButton("📊 Categories", callback_data="template_categories")
    )
    
    bot.reply_to(message, text, reply_markup=markup)

def handle_buy_credits(message):
    uid = message.from_user.id
    user = get_user(uid)
    
    text = f"""
💳 **BUY CREDITS**
━━━━━━━━━━━━━━━━━━━━
*Current Balance:* {user['credits'] or 0} credits
━━━━━━━━━━━━━━━━━━━━
**Credit Packages:**
• 100 credits - ৳10
• 500 credits - ৳40
• 1000 credits - ৳75
• 5000 credits - ৳350
━━━━━━━━━━━━━━━━━━━━
**To purchase credits:**
1. Send payment to Admin: @{Config.ADMIN_USERNAME}
2. Send transaction proof here
3. Credits will be added instantly
━━━━━━━━━━━━━━━━━━━━
"""
    
    markup = types.InlineKeyboardMarkup()
    markup.add(
        types.InlineKeyboardButton("💸 Send Payment Proof", callback_data="send_payment_proof"),
        types.InlineKeyboardButton("📞 Contact Admin", url=f"https://t.me/{Config.ADMIN_USERNAME}")
    )
    
    bot.reply_to(message, text, reply_markup=markup)

def handle_bot_control_menu(message):
    uid = message.from_user.id
    
    text = """
🔧 **BOT CONTROL**
━━━━━━━━━━━━━━━━━━━━
*Text Command Interface*
━━━━━━━━━━━━━━━━━━━━
**Available Commands:**
• `start <bot_id>` - Start a bot
• `stop <bot_id>` - Stop a bot
• `restart <bot_id>` - Restart a bot
• `logs <bot_id>` - View bot logs
• `status <bot_id>` - Check bot status
• `cmd <bot_id> <command>` - Send command to bot
━━━━━━━━━━━━━━━━━━━━
**Examples:**
`start 5` - Start bot with ID 5
`stop 3` - Stop bot with ID 3
`logs 7` - View logs for bot ID 7
━━━━━━━━━━━━━━━━━━━━
Type your command below:
"""
    
    set_user_session(uid, {'state': 'bot_control_mode'})
    bot.reply_to(message, text)

def handle_bot_control_command(message):
    uid = message.from_user.id
    text = message.text.lower()
    
    try:
        if text.startswith('start '):
            bot_id = int(text.split()[1])
            handle_deploy_bot_by_id(message, bot_id)
        elif text.startswith('stop '):
            bot_id = int(text.split()[1])
            handle_stop_bot_by_id(message, bot_id)
        elif text.startswith('restart '):
            bot_id = int(text.split()[1])
            handle_restart_bot_by_id(message, bot_id)
        elif text.startswith('logs '):
            bot_id = int(text.split()[1])
            handle_logs_by_id(message, bot_id)
        elif text.startswith('status '):
            bot_id = int(text.split()[1])
            handle_status_by_id(message, bot_id)
        elif text.startswith('cmd '):
            parts = text.split()
            if len(parts) >= 3:
                bot_id = int(parts[1])
                command = ' '.join(parts[2:])
                handle_bot_command(message, bot_id, command)
            else:
                bot.reply_to(message, "Usage: `cmd <bot_id> <command>`")
        else:
            bot.reply_to(message, "Invalid command. Type `help` for command list.")
    except (IndexError, ValueError):
        bot.reply_to(message, "Invalid format. Example: `start 5`")

def handle_deploy_bot_by_id(message, bot_id):
    uid = message.from_user.id
    
    bot_info = execute_db("SELECT * FROM deployments WHERE id=? AND user_id=?", (bot_id, uid), fetchone=True)
    if not bot_info:
        bot.reply_to(message, "❌ Bot not found or you don't own it!")
        return
    
    # Create a fake callback to use existing deployment function
    class FakeCallback:
        def __init__(self, message, bot_id):
            self.message = message
            self.data = f"select_{bot_id}"
            self.from_user = message.from_user
            self.id = "text_command"
    
    fake_call = FakeCallback(message, bot_id)
    start_deployment(fake_call, bot_id)

def handle_stop_bot_by_id(message, bot_id):
    uid = message.from_user.id
    
    bot_info = execute_db("SELECT * FROM deployments WHERE id=? AND user_id=?", (bot_id, uid), fetchone=True)
    if not bot_info:
        bot.reply_to(message, "❌ Bot not found or you don't own it!")
        return
    
    class FakeCallback:
        def __init__(self, message, bot_id):
            self.message = message
            self.data = f"stop_{bot_id}"
            self.from_user = message.from_user
            self.id = "text_command"
    
    fake_call = FakeCallback(message, bot_id)
    stop_bot(fake_call, bot_id)

def handle_restart_bot_by_id(message, bot_id):
    uid = message.from_user.id
    
    bot_info = execute_db("SELECT * FROM deployments WHERE id=? AND user_id=?", (bot_id, uid), fetchone=True)
    if not bot_info:
        bot.reply_to(message, "❌ Bot not found or you don't own it!")
        return
    
    class FakeCallback:
        def __init__(self, message, bot_id):
            self.message = message
            self.data = f"restart_{bot_id}"
            self.from_user = message.from_user
            self.id = "text_command"
    
    fake_call = FakeCallback(message, bot_id)
    restart_bot(fake_call, bot_id)

def handle_logs_by_id(message, bot_id):
    uid = message.from_user.id
    
    bot_info = execute_db("SELECT * FROM deployments WHERE id=? AND user_id=?", (bot_id, uid), fetchone=True)
    if not bot_info:
        bot.reply_to(message, "❌ Bot not found or you don't own it!")
        return
    
    class FakeCallback:
        def __init__(self, message, bot_id):
            self.message = message
            self.data = f"logs_{bot_id}"
            self.from_user = message.from_user
            self.id = "text_command"
    
    fake_call = FakeCallback(message, bot_id)
    show_bot_logs(fake_call, bot_id)

def handle_status_by_id(message, bot_id):
    uid = message.from_user.id
    
    bot_info = execute_db("SELECT * FROM deployments WHERE id=? AND user_id=?", (bot_id, uid), fetchone=True)
    if not bot_info:
        bot.reply_to(message, "❌ Bot not found or you don't own it!")
        return
    
    bot_name = bot_info['bot_name']
    status = bot_info['status']
    pid = bot_info['pid']
    start_time = bot_info['start_time']
    restart_count = bot_info['restart_count']
    
    is_running = False
    if pid:
        try:
            os.kill(pid, 0)
            is_running = True
        except:
            pass
    
    uptime = calculate_uptime(start_time) if start_time else "N/A"
    
    text = f"""
📊 **BOT STATUS**
━━━━━━━━━━━━━━━━━━━━
🤖 **Name:** {bot_name}
🆔 **ID:** {bot_id}
📊 **Status:** {"🟢 Running" if is_running else "🔴 Stopped"}
⚙️ **PID:** {pid if pid else "N/A"}
⏱️ **Uptime:** {uptime}
🔄 **Restarts:** {restart_count}
━━━━━━━━━━━━━━━━━━━━
"""
    
    bot.reply_to(message, text)

def handle_bot_command(message, bot_id, command):
    uid = message.from_user.id
    
    bot_info = execute_db("SELECT * FROM deployments WHERE id=? AND user_id=?", (bot_id, uid), fetchone=True)
    if not bot_info:
        bot.reply_to(message, "❌ Bot not found or you don't own it!")
        return
    
    # Store command for bot to process
    if bot_id not in bot_commands:
        bot_commands[bot_id] = []
    
    bot_commands[bot_id].append({
        'user_id': uid,
        'command': command,
        'timestamp': datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    })
    
    # Keep only last 10 commands
    if len(bot_commands[bot_id]) > 10:
        bot_commands[bot_id] = bot_commands[bot_id][-10:]
    
    bot.reply_to(message, f"✅ Command sent to bot {bot_id}: `{command}`")

def handle_bot_command_input(message):
    uid = message.from_user.id
    session = get_user_session(uid)
    
    if session['state'] == 'command_waiting_bot_id':
        try:
            bot_id = int(message.text)
            bot_info = execute_db("SELECT * FROM deployments WHERE id=? AND user_id=?", (bot_id, uid), fetchone=True)
            if not bot_info:
                bot.reply_to(message, "❌ Bot not found or you don't own it!")
                clear_user_session(uid)
                return
            
            set_user_session(uid, {'state': f'command_{bot_id}', 'bot_id': bot_id})
            bot.reply_to(message, f"💬 Now sending commands to bot {bot_id}. Type commands or 'exit' to stop.")
        except ValueError:
            bot.reply_to(message, "❌ Invalid bot ID. Please enter a number.")
    
    elif session['state'].startswith('command_'):
        bot_id = session.get('bot_id')
        if message.text.lower() == 'exit':
            clear_user_session(uid)
            bot.reply_to(message, "✅ Exited command mode.")
            return
        
        handle_bot_command(message, bot_id, message.text)

def handle_admin_panel(message):
    uid = message.from_user.id
    if uid == Config.ADMIN_ID:
        text = """
👑 **ADMIN CONTROL PANEL v4.0**
━━━━━━━━━━━━━━━━━━━━
*Ultimate Management System*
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
    elif button_text == "📊 Credits Manage":
        manage_credits_admin(message)
    elif button_text == "🛒 Market Manage":
        manage_marketplace_admin(message)
    elif button_text == "📁 Template Manage":
        manage_templates_admin(message)

# Admin management functions
def manage_credits_admin(message):
    uid = message.from_user.id
    set_user_session(uid, {'state': 'admin_credits_menu'})
    
    text = """
💰 **CREDITS MANAGEMENT**
━━━━━━━━━━━━━━━━━━━━
**Options:**
1. Add credits to user
2. Remove credits from user
3. View user balance
4. Set user balance
5. View all balances
━━━━━━━━━━━━━━━━━━━━
Type the option number or 'cancel':
"""
    bot.reply_to(message, text)

def manage_marketplace_admin(message):
    uid = message.from_user.id
    
    # Get marketplace stats
    total_listings = execute_db("SELECT COUNT(*) FROM deployments WHERE for_sale=1", fetchone=True)
    total_listings = total_listings[0] if total_listings else 0
    
    total_sales = execute_db("SELECT COUNT(*) FROM marketplace_sales", fetchone=True)
    total_sales = total_sales[0] if total_sales else 0
    
    total_credits = execute_db("SELECT SUM(price_credits) FROM marketplace_sales", fetchone=True)
    total_credits = total_credits[0] if total_credits and total_credits[0] else 0
    
    text = f"""
🛒 **MARKETPLACE MANAGEMENT**
━━━━━━━━━━━━━━━━━━━━
📊 **Statistics:**
• Active Listings: {total_listings}
• Total Sales: {total_sales}
• Total Credits: {total_credits}
━━━━━━━━━━━━━━━━━━━━
**Options:**
1. View all listings
2. Remove listing
3. View sales report
4. Manage featured bots
━━━━━━━━━━━━━━━━━━━━
"""
    
    markup = types.InlineKeyboardMarkup(row_width=2)
    markup.add(
        types.InlineKeyboardButton("📋 All Listings", callback_data="admin_view_listings"),
        types.InlineKeyboardButton("💰 Sales Report", callback_data="admin_sales_report"),
        types.InlineKeyboardButton("⭐ Featured Bots", callback_data="admin_featured_bots"),
        types.InlineKeyboardButton("📊 Statistics", callback_data="admin_market_stats")
    )
    
    bot.reply_to(message, text, reply_markup=markup)

def manage_templates_admin(message):
    uid = message.from_user.id
    
    templates = execute_db("SELECT COUNT(*) FROM bot_templates", fetchone=True)
    template_count = templates[0] if templates else 0
    
    downloads = execute_db("SELECT SUM(downloads) FROM bot_templates", fetchone=True)
    total_downloads = downloads[0] if downloads and downloads[0] else 0
    
    text = f"""
📁 **TEMPLATE MANAGEMENT**
━━━━━━━━━━━━━━━━━━━━
📊 **Statistics:**
• Total Templates: {template_count}
• Total Downloads: {total_downloads}
━━━━━━━━━━━━━━━━━━━━
**Options:**
1. Add new template
2. Edit template
3. Delete template
4. Manage categories
5. Set featured templates
━━━━━━━━━━━━━━━━━━━━
"""
    
    markup = types.InlineKeyboardMarkup(row_width=2)
    markup.add(
        types.InlineKeyboardButton("➕ Add Template", callback_data="admin_add_template"),
        types.InlineKeyboardButton("✏️ Edit Template", callback_data="admin_edit_template"),
        types.InlineKeyboardButton("🗑️ Delete Template", callback_data="admin_delete_template"),
        types.InlineKeyboardButton("⭐ Featured", callback_data="admin_featured_templates")
    )
    
    bot.reply_to(message, text, reply_markup=markup)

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
        
        safe_name = secure_filename(original_name)
        
        counter = 1
        original_safe_name = safe_name
        while (project_path / safe_name).exists():
            name_parts = original_safe_name.rsplit('.', 1)
            safe_name = f"{name_parts[0]}_{counter}.{name_parts[1]}"
            counter += 1
        
        file_path = project_path / safe_name
        file_path.write_bytes(downloaded)
        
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
        # Handle main menu callbacks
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
        elif call.data == "use_template":
            handle_templates(call.message)
        elif call.data == "browse_bots":
            browse_marketplace_bots(call)
        elif call.data == "sell_bot_menu":
            sell_bot_menu(call)
        elif call.data == "my_sales":
            show_my_sales(call)
        elif call.data == "buy_credits":
            handle_buy_credits(call.message)
        
        # Bot management callbacks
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
        
        elif call.data.startswith("sell_"):
            bot_id = call.data.split("_")[1]
            start_sell_bot(call, bot_id)
        
        elif call.data.startswith("buy_bot_"):
            bot_id = call.data.split("_")[2]
            confirm_buy_bot(call, bot_id)
        
        elif call.data.startswith("confirm_buy_"):
            bot_id = call.data.split("_")[2]
            purchase_bot(call, bot_id)
        
        elif call.data.startswith("view_template_"):
            template_id = call.data.split("_")[2]
            view_template_details(call, template_id)
        
        elif call.data.startswith("use_template_"):
            template_id = call.data.split("_")[2]
            use_template(call, template_id)
        
        # Admin callbacks
        elif call.data == "admin_panel":
            if uid == Config.ADMIN_ID:
                handle_admin_panel(call.message)
        
    except Exception as e:
        logger.error(f"Callback error: {e}")
        bot.answer_callback_query(call.id, "⚠️ Error occurred!")

# Text input handler for bot names and other inputs
@bot.message_handler(func=lambda message: get_user_session(message.from_user.id).get('state') == 'waiting_for_bot_name')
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
        bot.answer_callback_query(call.id, "❌ Bot not found!")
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
    for_sale = bot_info['for_sale']
    price_credits = bot_info['price_credits']
    category = bot_info['category']
    
    is_running = False
    if pid:
        try:
            os.kill(pid, 0)
            is_running = True
        except:
            pass
    
    sale_info = f"💰 **For Sale:** {price_credits} credits\n" if for_sale == 1 else ""
    
    text = f"""
🤖 **BOT DETAILS**
━━━━━━━━━━━━━━━━━━━━
*Auto-Recovery: {'ENABLED ✅' if auto_restart == 1 else 'DISABLED ❌'}*
━━━━━━━━━━━━━━━━━━━━
**Name:** {bot_name}
**File:** `{filename}`
**Status:** {"🟢 Running" if is_running else "🔴 Stopped"}
**Username:** {bot_username or 'Not set'}
**Category:** {category or 'Not set'}
**Banned:** {'🚫 Yes' if is_banned == 1 else '✅ No'}
{sale_info}**Created:** {created_at}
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
                'version': 'ZEN X HOST BOT v4.0'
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
        
        if pid:
            try:
                os.kill(pid, signal.SIGTERM)
            except:
                pass
        
        file_path = project_path / filename
        if file_path.exists():
            file_path.unlink()
        
        execute_db("DELETE FROM deployments WHERE id=?", (bot_id,), commit=True)
        execute_db("DELETE FROM bot_logs WHERE bot_id=?", (bot_id,), commit=True)
    
    bot.answer_callback_query(call.id, "✅ Bot deleted successfully!")
    handle_my_bots(call.message)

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

# Marketplace functions
def browse_marketplace_bots(call):
    uid = call.from_user.id
    bots = get_bots_for_sale(20)
    
    if not bots:
        text = """
🛒 **MARKETPLACE**
━━━━━━━━━━━━━━━━━━━━
No bots available for sale.
━━━━━━━━━━━━━━━━━━━━
"""
        bot.edit_message_text(text, call.message.chat.id, call.message.message_id)
        return
    
    text = """
🛒 **MARKETPLACE BOTS**
━━━━━━━━━━━━━━━━━━━━
*Available for purchase:*
━━━━━━━━━━━━━━━━━━━━
"""
    
    markup = types.InlineKeyboardMarkup(row_width=1)
    
    for bot_item in bots[:10]:
        text += f"\n🤖 **{bot_item['bot_name']}**\n"
        text += f"💰 Price: {bot_item['price_credits']} credits\n"
        text += f"👤 Seller: @{bot_item['seller_username']}\n"
        text += f"📁 Category: {bot_item['category'] or 'General'}\n"
        text += f"👁️ Views: {bot_item['views']} | 🛒 Purchases: {bot_item['purchases']}\n"
        text += "━━━━━━━━━━━━━━━━━━━━\n"
        
        markup.add(types.InlineKeyboardButton(
            f"🛒 {bot_item['bot_name']} - {bot_item['price_credits']} credits",
            callback_data=f"buy_bot_{bot_item['id']}"
        ))
    
    markup.add(
        types.InlineKeyboardButton("🔙 Back", callback_data="marketplace"),
        types.InlineKeyboardButton("🔄 Refresh", callback_data="browse_bots")
    )
    
    bot.edit_message_text(text, call.message.chat.id, call.message.message_id, reply_markup=markup)

def sell_bot_menu(call):
    uid = call.from_user.id
    bots = get_user_bots(uid)
    
    if not bots:
        text = """
💰 **SELL BOT**
━━━━━━━━━━━━━━━━━━━━
You don't have any bots to sell.
━━━━━━━━━━━━━━━━━━━━
"""
        bot.edit_message_text(text, call.message.chat.id, call.message.message_id)
        return
    
    text = """
💰 **SELECT BOT TO SELL**
━━━━━━━━━━━━━━━━━━━━
Choose a bot from your collection:
━━━━━━━━━━━━━━━━━━━━
"""
    
    markup = types.InlineKeyboardMarkup(row_width=1)
    
    for bot_item in bots:
        if bot_item['for_sale'] == 0:
            markup.add(types.InlineKeyboardButton(
                f"🤖 {bot_item['bot_name']}",
                callback_data=f"sell_{bot_item['id']}"
            ))
    
    markup.add(types.InlineKeyboardButton("🔙 Back", callback_data="marketplace"))
    
    bot.edit_message_text(text, call.message.chat.id, call.message.message_id, reply_markup=markup)

def start_sell_bot(call, bot_id):
    uid = call.from_user.id
    
    bot_info = execute_db("SELECT * FROM deployments WHERE id=? AND user_id=?", (bot_id, uid), fetchone=True)
    if not bot_info:
        bot.answer_callback_query(call.id, "❌ Bot not found!")
        return
    
    set_user_session(uid, {
        'state': 'selling_bot',
        'bot_id': bot_id
    })
    
    text = f"""
💰 **SELL BOT: {bot_info['bot_name']}**
━━━━━━━━━━━━━━━━━━━━
Enter the price in credits:
━━━━━━━━━━━━━━━━━━━━
**Minimum:** 10 credits
**Maximum:** 10000 credits
━━━━━━━━━━━━━━━━━━━━
Type the price or 'cancel' to abort:
"""
    
    bot.edit_message_text(text, call.message.chat.id, call.message.message_id)

@bot.message_handler(func=lambda message: get_user_session(message.from_user.id).get('state') == 'selling_bot')
def process_sell_price(message):
    uid = message.from_user.id
    session = get_user_session(uid)
    
    if message.text.lower() == 'cancel':
        clear_user_session(uid)
        bot.reply_to(message, "❌ Sale cancelled.")
        return
    
    try:
        price = int(message.text)
        if price < 10 or price > 10000:
            bot.reply_to(message, "❌ Price must be between 10 and 10000 credits!")
            return
        
        bot_id = session['bot_id']
        execute_db("UPDATE deployments SET for_sale=1, price_credits=? WHERE id=?", (price, bot_id), commit=True)
        
        clear_user_session(uid)
        
        bot.reply_to(message, f"""
✅ **BOT LISTED FOR SALE**
━━━━━━━━━━━━━━━━━━━━
Price: {price} credits
━━━━━━━━━━━━━━━━━━━━
Your bot is now available in the marketplace!
""")
        
    except ValueError:
        bot.reply_to(message, "❌ Please enter a valid number!")

def confirm_buy_bot(call, bot_id):
    uid = call.from_user.id
    
    bot_info = execute_db("SELECT d.*, u.username as seller_username FROM deployments d JOIN users u ON d.user_id = u.id WHERE d.id=?", (bot_id,), fetchone=True)
    if not bot_info:
        bot.answer_callback_query(call.id, "❌ Bot not found!")
        return
    
    if bot_info['user_id'] == uid:
        bot.answer_callback_query(call.id, "❌ You cannot buy your own bot!")
        return
    
    user = get_user(uid)
    if user['credits'] < bot_info['price_credits']:
        bot.answer_callback_query(call.id, "❌ Insufficient credits!")
        return
    
    text = f"""
🛒 **CONFIRM PURCHASE**
━━━━━━━━━━━━━━━━━━━━
🤖 **Bot:** {bot_info['bot_name']}
💰 **Price:** {bot_info['price_credits']} credits
👤 **Seller:** @{bot_info['seller_username']}
📁 **File:** `{bot_info['filename']}`
━━━━━━━━━━━━━━━━━━━━
**Your Credits:** {user['credits']} credits
**After Purchase:** {user['credits'] - bot_info['price_credits']} credits
━━━━━━━━━━━━━━━━━━━━
Are you sure you want to buy this bot?
"""
    
    markup = types.InlineKeyboardMarkup(row_width=2)
    markup.add(
        types.InlineKeyboardButton("✅ Confirm Purchase", callback_data=f"confirm_buy_{bot_id}"),
        types.InlineKeyboardButton("❌ Cancel", callback_data="browse_bots")
    )
    
    bot.edit_message_text(text, call.message.chat.id, call.message.message_id, reply_markup=markup)

def purchase_bot(call, bot_id):
    uid = call.from_user.id
    
    bot_info = execute_db("SELECT * FROM deployments WHERE id=?", (bot_id,), fetchone=True)
    if not bot_info:
        bot.answer_callback_query(call.id, "❌ Bot not found!")
        return
    
    user = get_user(uid)
    if user['credits'] < bot_info['price_credits']:
        bot.answer_callback_query(call.id, "❌ Insufficient credits!")
        return
    
    # Start transaction
    try:
        # Deduct credits from buyer
        new_buyer_credits = user['credits'] - bot_info['price_credits']
        execute_db("UPDATE users SET credits=? WHERE id=?", (new_buyer_credits, uid), commit=True)
        
        # Add credits to seller
        seller = get_user(bot_info['user_id'])
        new_seller_credits = (seller['credits'] or 0) + bot_info['price_credits']
        execute_db("UPDATE users SET credits=? WHERE id=?", (new_seller_credits, bot_info['user_id']), commit=True)
        
        # Copy bot file for new owner
        original_file = project_path / bot_info['filename']
        new_filename = f"bot_{bot_id}_copy_{int(time.time())}.py"
        new_file = project_path / new_filename
        
        if original_file.exists():
            shutil.copy2(original_file, new_file)
        
        # Create new deployment for buyer
        created_at = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        execute_db("""
            INSERT INTO deployments 
            (user_id, bot_name, filename, pid, start_time, status, last_active, 
             auto_restart, created_at, updated_at, bot_username, token, category) 
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            uid, f"{bot_info['bot_name']} (Purchased)", new_filename, 0, None, "Uploaded", created_at,
            1, created_at, created_at, bot_info['bot_username'], bot_info['token'], bot_info['category']
        ), commit=True)
        
        # Record sale
        execute_db("""
            INSERT INTO marketplace_sales 
            (bot_id, seller_id, buyer_id, price_credits, sold_at) 
            VALUES (?, ?, ?, ?, ?)
        """, (bot_id, bot_info['user_id'], uid, bot_info['price_credits'], created_at), commit=True)
        
        # Remove from marketplace
        execute_db("UPDATE deployments SET for_sale=0 WHERE id=?", (bot_id,), commit=True)
        
        # Notify seller
        seller_message = f"""
💰 **BOT SOLD!**
━━━━━━━━━━━━━━━━━━━━
Your bot **{bot_info['bot_name']}** has been sold!
━━━━━━━━━━━━━━━━━━━━
**Price:** {bot_info['price_credits']} credits
**New Balance:** {new_seller_credits} credits
━━━━━━━━━━━━━━━━━━━━
"""
        bot.send_message(bot_info['user_id'], seller_message)
        
        # Success message for buyer
        text = f"""
✅ **PURCHASE COMPLETED**
━━━━━━━━━━━━━━━━━━━━
🤖 **Bot:** {bot_info['bot_name']}
💰 **Price:** {bot_info['price_credits']} credits
📁 **File:** `{new_filename}`
━━━━━━━━━━━━━━━━━━━━
**Your Credits:** {new_buyer_credits} credits
━━━━━━━━━━━━━━━━━━━━
The bot has been added to your collection!
"""
        bot.edit_message_text(text, call.message.chat.id, call.message.message_id)
        
    except Exception as e:
        logger.error(f"Purchase error: {e}")
        bot.answer_callback_query(call.id, f"❌ Error: {str(e)[:50]}")

def show_my_sales(call):
    uid = call.from_user.id
    
    sales = execute_db("""
        SELECT m.*, d.bot_name, u.username as buyer_username
        FROM marketplace_sales m
        JOIN deployments d ON m.bot_id = d.id
        LEFT JOIN users u ON m.buyer_id = u.id
        WHERE m.seller_id=?
        ORDER BY m.sold_at DESC
        LIMIT 20
    """, (uid,), fetchall=True) or []
    
    if not sales:
        text = """
💰 **MY SALES**
━━━━━━━━━━━━━━━━━━━━
No sales yet.
━━━━━━━━━━━━━━━━━━━━
"""
        bot.edit_message_text(text, call.message.chat.id, call.message.message_id)
        return
    
    total_credits = sum(sale['price_credits'] for sale in sales)
    
    text = f"""
💰 **MY SALES**
━━━━━━━━━━━━━━━━━━━━
**Total Sales:** {len(sales)}
**Total Credits:** {total_credits}
━━━━━━━━━━━━━━━━━━━━
"""
    
    for sale in sales[:10]:
        text += f"\n🤖 **{sale['bot_name']}**\n"
        text += f"💰 {sale['price_credits']} credits\n"
        text += f"👤 Buyer: @{sale['buyer_username'] or 'Unknown'}\n"
        text += f"📅 {sale['sold_at']}\n"
        text += "━━━━━━━━━━━━━━━━━━━━\n"
    
    markup = types.InlineKeyboardMarkup()
    markup.add(types.InlineKeyboardButton("🔙 Back", callback_data="marketplace"))
    
    bot.edit_message_text(text, call.message.chat.id, call.message.message_id, reply_markup=markup)

# Template functions
def view_template_details(call, template_id):
    template = execute_db("SELECT * FROM bot_templates WHERE id=?", (template_id,), fetchone=True)
    
    if not template:
        bot.answer_callback_query(call.id, "❌ Template not found!")
        return
    
    text = f"""
📁 **TEMPLATE DETAILS**
━━━━━━━━━━━━━━━━━━━━
**Name:** {template['name']}
**Category:** {template['category']}
**Price:** {template['price_credits']} credits
**Downloads:** {template['downloads']}
**Rating:** {template['rating']}/5.0
━━━━━━━━━━━━━━━━━━━━
**Description:**
{template['description']}
━━━━━━━━━━━━━━━━━━━━
"""
    
    markup = types.InlineKeyboardMarkup(row_width=2)
    if template['price_credits'] > 0:
        markup.add(types.InlineKeyboardButton(f"💰 Buy ({template['price_credits']} credits)", callback_data=f"buy_template_{template_id}"))
    else:
        markup.add(types.InlineKeyboardButton("🆓 Use Template", callback_data=f"use_template_{template_id}"))
    
    markup.add(types.InlineKeyboardButton("🔙 Back", callback_data="templates"))
    
    bot.edit_message_text(text, call.message.chat.id, call.message.message_id, reply_markup=markup)

def use_template(call, template_id):
    uid = call.from_user.id
    template = execute_db("SELECT * FROM bot_templates WHERE id=?", (template_id,), fetchone=True)
    
    if not template:
        bot.answer_callback_query(call.id, "❌ Template not found!")
        return
    
    if template['price_credits'] > 0:
        user = get_user(uid)
        if user['credits'] < template['price_credits']:
            bot.answer_callback_query(call.id, "❌ Insufficient credits!")
            return
        
        # Deduct credits
        new_credits = user['credits'] - template['price_credits']
        execute_db("UPDATE users SET credits=? WHERE id=?", (new_credits, uid), commit=True)
    
    # Create bot from template
    bot_name = f"{template['name']} (Template)"
    filename = f"template_{template_id}_{int(time.time())}.py"
    file_path = project_path / filename
    
    try:
        # Write template code to file
        with open(file_path, 'w', encoding='utf-8') as f:
            f.write(template['code'])
        
        # Update template downloads
        execute_db("UPDATE bot_templates SET downloads=downloads+1 WHERE id=?", (template_id,), commit=True)
        
        # Create deployment record
        created_at = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        execute_db("""
            INSERT INTO deployments 
            (user_id, bot_name, filename, pid, start_time, status, last_active, 
             auto_restart, created_at, updated_at, bot_username, token, category, template_id) 
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            uid, bot_name, filename, 0, None, "Uploaded", created_at,
            1, created_at, created_at, None, None, template['category'], template_id
        ), commit=True)
        
        text = f"""
✅ **TEMPLATE CREATED**
━━━━━━━━━━━━━━━━━━━━
🤖 **Bot:** {bot_name}
📁 **File:** `{filename}`
📊 **Status:** Ready to deploy
━━━━━━━━━━━━━━━━━━━━
The bot has been created from template!
You can now deploy it from "My Bots".
"""
        
        markup = types.InlineKeyboardMarkup()
        markup.add(
            types.InlineKeyboardButton("🤖 My Bots", callback_data="my_bots"),
            types.InlineKeyboardButton("🚀 Deploy Now", callback_data="deploy_new")
        )
        
        bot.edit_message_text(text, call.message.chat.id, call.message.message_id, reply_markup=markup)
        
    except Exception as e:
        logger.error(f"Template error: {e}")
        bot.answer_callback_query(call.id, f"❌ Error: {str(e)[:50]}")

# ==================== FLASK WEB SERVER ====================

@app.route('/')
def index():
    return jsonify({
        "status": "online",
        "service": "ZEN X Bot Hosting v4.0",
        "version": "4.0",
        "endpoints": {
            "/status": "System status",
            "/api/stats": "System statistics",
            "/api/bots": "All bots",
            "/api/users": "All users",
            "/api/nodes": "Hosting nodes",
            "/health": "Health check"
        }
    })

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
            'version': '4.0',
            'auto_recovery': True,
            'total_bots': total_bots,
            'running_bots': running_bots,
            'total_users': total_users,
            'total_nodes': len(Config.HOSTING_NODES),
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
                   d.restart_count, d.bot_username, d.created_at, d.category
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
                'created_at': dep['created_at'],
                'category': dep['category']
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
        
        marketplace_sales = execute_db("SELECT COUNT(*) FROM marketplace_sales", fetchone=True)
        marketplace_sales = marketplace_sales[0] if marketplace_sales else 0
        
        return jsonify({
            'total_bots': total_bots,
            'running_bots': running_bots,
            'stopped_bots': total_bots - running_bots,
            'total_users': total_users,
            'prime_users': prime_users,
            'free_users': total_users - prime_users,
            'marketplace_sales': marketplace_sales,
            'total_nodes': len(Config.HOSTING_NODES),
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
                'last_active': bot['last_active'],
                'category': bot['category']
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
                   join_date, total_bots_deployed, total_deployments, credits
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
                'total_deployments': user['total_deployments'],
                'credits': user['credits'] or 0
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
            'auto_restart': bool(bot['auto_restart']),
            'category': bot['category'],
            'for_sale': bool(bot['for_sale']),
            'price_credits': bot['price_credits']
        }
        
        return jsonify(result)
    except Exception as e:
        logger.error(f"Error getting bot details: {e}")
        return jsonify({'error': str(e)}), 500

@app.route('/health')
def health_check():
    """Health check endpoint for monitoring"""
    try:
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
    logger.info("🤖 ZEN X Bot Hosting v4.0 Starting...")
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
