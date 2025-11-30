#!/usr/bin/env python3
"""
High-performance Facebook account checker bot - Railway Version
"""

import asyncio
import json
import os
import logging
from typing import Dict, List
import time

import aiohttp
import aiofiles
from aiohttp import ClientError, TCPConnector

from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.ext import Application, CommandHandler, CallbackQueryHandler, ContextTypes

# ---------------------------
# Configuration from Environment Variables (for Railway)
# ---------------------------
TOKEN_BOT = os.environ.get("BOT_TOKEN", "8392193450:AAFRb_GlnBfWe-adEYS1rBMldH0q6tf_10s")
USER_ID = int(os.environ.get("USER_ID", "922513007"))
CONCURRENCY = int(os.environ.get("CONCURRENCY", "500"))
CHECK_INTERVAL = int(os.environ.get("CHECK_INTERVAL", "10800"))  # 3 hours default

IDS_FILE = "Ids.txt"
RESULTS_FOLDER = "Results"

# Concurrency & batching
CONNECTOR_LIMIT = 1000
REQUEST_TIMEOUT = 20
API_URL = "https://check.fb.tools/api/check/account"
BATCH_SIZE = 1

# HTTP headers used by requests
HEADERS = {
    "sec-ch-ua-platform": '"Windows"',
    "Authorization": "",
    "Referer": "https://check.fb.tools/",
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/142.0.0.0 Safari/537.36",
    "sec-ch-ua": '"Chromium";v="142", "Google Chrome";v="142", "Not_A Brand";v="99"',
    "Content-Type": "application/json",
    "sec-ch-ua-mobile": "?0",
}

# Output files
FILES = {
    "VALID": os.path.join(RESULTS_FOLDER, "valid.txt"),
    "INVALID": os.path.join(RESULTS_FOLDER, "invalid.txt"),
    "ERROR": os.path.join(RESULTS_FOLDER, "errors.txt"),
    "NONEXISTENT": os.path.join(RESULTS_FOLDER, "nonexistent.txt"),
}

# ---------------------------
# Setup
# ---------------------------
os.makedirs(RESULTS_FOLDER, exist_ok=True)

logging.basicConfig(
    format="%(asctime)s - %(levelname)s - %(message)s", 
    level=logging.INFO
)
logger = logging.getLogger("fb_checker_railway")

# Async-safe stats and lock
stats_lock = asyncio.Lock()
stats: Dict[str, int] = {
    "VALID": 0,
    "INVALID": 0,
    "ERROR": 0,
    "NONEXISTENT": 0,
    "total_checked": 0,
}

# Semaphore for concurrency control
sem = asyncio.Semaphore(CONCURRENCY)

# Track if bot is running
bot_running = False

# ---------------------------
# Utility functions
# ---------------------------
async def read_ids() -> List[str]:
    """Read IDs from IDS_FILE, return list of non-empty lines."""
    if not os.path.exists(IDS_FILE):
        return []
    async with aiofiles.open(IDS_FILE, "r", encoding="utf-8") as f:
        content = await f.read()
    return [line.strip() for line in content.splitlines() if line.strip()]

async def reset_all_results():
    """Clear stats and truncate old result files before each run."""
    global stats
    async with stats_lock:
        stats = {
            "VALID": 0,
            "INVALID": 0,
            "ERROR": 0,
            "NONEXISTENT": 0,
            "total_checked": 0,
        }

    # Truncate files asynchronously
    for path in FILES.values():
        try:
            async with aiofiles.open(path, "w", encoding="utf-8") as f:
                await f.write("")
        except Exception as e:
            logger.error(f"Failed to reset file {path}: {e}")

async def save_line_async(status: str, line: str):
    """Append a line to the appropriate file asynchronously."""
    path = FILES.get(status, FILES["ERROR"])
    try:
        async with aiofiles.open(path, "a", encoding="utf-8") as f:
            await f.write(line + "\n")
    except Exception as e:
        logger.error(f"Failed writing to {path}: {e}")

async def update_stats_safe(status: str, count: int = 1):
    """Update global stats safely with an asyncio lock."""
    async with stats_lock:
        if status not in stats:
            stats["ERROR"] += count
        else:
            stats[status] += count
        stats["total_checked"] += count

def normalize_status(status_raw: str) -> str:
    """Map various API status strings to our canonical keys."""
    if not status_raw:
        return "ERROR"
    key = status_raw.strip().upper()
    if key in FILES:
        return key
    # heuristics
    if any(k in key for k in ("VALID", "ACTIVE", "OK")):
        return "VALID"
    if any(k in key for k in ("INVALID", "BAD", "LOCKED", "SUSPENDED")):
        return "INVALID"
    if any(k in key for k in ("NON", "NOT", "NOTFOUND", "NOT_FOUND", "NO_EXIST")):
        return "NONEXISTENT"
    return "ERROR"

def format_message(results: Dict[str, int]) -> str:
    """Return an HTML formatted summary message for Telegram."""
    msg = "<b>📊 Account Check Results</b>\n\n"
    msg += "═══════════════════\n"
    msg += f"✅ <b>Valid accounts:</b> {results.get('VALID', 0)}\n"
    msg += f"❌ <b>Invalid accounts:</b> {results.get('INVALID', 0)}\n"
    msg += f"⚠️ <b>Errors:</b> {results.get('ERROR', 0)}\n"
    msg += f"🔍 <b>Nonexistent:</b> {results.get('NONEXISTENT', 0)}\n"
    msg += "═══════════════════\n"
    msg += f"📈 <b>Total checked:</b> {results.get('total_checked', 0)}\n"
    return msg

# ---------------------------
# HTTP / API logic (async)
# ---------------------------
async def process_single(session: aiohttp.ClientSession, uid: str):
    """Send the single-UID payload to API_URL and handle response."""
    async with sem:
        payload = {"inputData": [uid], "checkFriends": False, "userLang": "en"}
        try:
            async with session.post(API_URL, json=payload, timeout=REQUEST_TIMEOUT) as resp:
                text = await resp.text()
                try:
                    data = await resp.json()
                except Exception:
                    try:
                        data = json.loads(text)
                    except Exception:
                        logger.error(f"Failed to parse JSON for uid {uid}")
                        await save_line_async("ERROR", f"{uid}|INVALID_JSON")
                        await update_stats_safe("ERROR", 1)
                        return

                for item in data.get("data", []):
                    uid_resp = item.get("uid") or item.get("id") or uid
                    status_field = item.get("status")
                    status_name = None
                    if isinstance(status_field, dict):
                        status_name = status_field.get("name")
                    elif isinstance(status_field, str):
                        status_name = status_field
                    else:
                        status_name = item.get("result") or item.get("state") or None

                    key = normalize_status(status_name)
                    await save_line_async(key, uid_resp)
                    await update_stats_safe(key, 1)
                
                if not data.get("data"):
                    await save_line_async("ERROR", f"{uid}|NO_DATA")
                    await update_stats_safe("ERROR", 1)
                    
        except asyncio.TimeoutError:
            await save_line_async("ERROR", f"{uid}|TIMEOUT")
            await update_stats_safe("ERROR", 1)
        except ClientError as e:
            await save_line_async("ERROR", f"{uid}|CLIENT_ERROR")
            await update_stats_safe("ERROR", 1)
        except Exception as e:
            await save_line_async("ERROR", f"{uid}|EXC")
            await update_stats_safe("ERROR", 1)

# ---------------------------
# High-level check runner
# ---------------------------
async def check_accounts(context: ContextTypes.DEFAULT_TYPE):
    """Read IDs, clear old results, and concurrently check each ID."""
    global bot_running
    
    if bot_running:
        await context.bot.send_message(chat_id=USER_ID, text="⚠️ Check is already running!")
        return
        
    bot_running = True
    start_time = time.time()
    
    try:
        ids = await read_ids()
        if not ids:
            await context.bot.send_message(chat_id=USER_ID, text="⚠️ No IDs found in Ids.txt")
            bot_running = False
            return

        total_ids = len(ids)
        await context.bot.send_message(chat_id=USER_ID, text=f"🔄 Starting check for {total_ids} accounts...")

        # Reset results
        await reset_all_results()

        connector = TCPConnector(limit=CONNECTOR_LIMIT, ssl=False)
        timeout = aiohttp.ClientTimeout(total=None, sock_connect=REQUEST_TIMEOUT, sock_read=REQUEST_TIMEOUT)
        headers = dict(HEADERS)

        async with aiohttp.ClientSession(connector=connector, timeout=timeout, headers=headers) as session:
            tasks = [process_single(session, uid) for uid in ids]
            
            # Process in chunks to avoid memory issues
            chunk_size = 1000
            for i in range(0, len(tasks), chunk_size):
                chunk = tasks[i:i + chunk_size]
                await asyncio.gather(*chunk, return_exceptions=True)
                
                # Progress update every chunk
                progress = min(i + chunk_size, total_ids)
                if i % 5000 == 0:  # Update every 5000 accounts
                    await context.bot.send_message(
                        chat_id=USER_ID, 
                        text=f"📊 Progress: {progress}/{total_ids} accounts checked..."
                    )

        # Send final summary
        async with stats_lock:
            snapshot = dict(stats)
        
        end_time = time.time()
        duration = end_time - start_time
        
        message = format_message(snapshot)
        message += f"\n⏱️ <b>Duration:</b> {duration:.2f} seconds"
        
        await context.bot.send_message(chat_id=USER_ID, text=message, parse_mode="HTML")
        
    except Exception as e:
        logger.error(f"Error in check_accounts: {e}")
        await context.bot.send_message(chat_id=USER_ID, text=f"❌ Error during check: {str(e)}")
    finally:
        bot_running = False

# ---------------------------
# Bot Handlers
# ---------------------------
async def start_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    keyboard = [
        [InlineKeyboardButton("🔍 Manual check", callback_data="manual_check")],
        [InlineKeyboardButton("📊 Status", callback_data="status")]
    ]
    reply_markup = InlineKeyboardMarkup(keyboard)
    await update.message.reply_text(
        "Hi! This is the Facebook account checker bot deployed on Railway.\n\n"
        f"✅ Automatic checks every {CHECK_INTERVAL//3600} hours\n"
        "🔍 Press the button to run a manual check now.",
        reply_markup=reply_markup,
    )

async def manual_check_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    
    if bot_running:
        await query.edit_message_text("⚠️ Check is already running! Please wait...")
        return
        
    await query.edit_message_text("🔄 Running manual check...")
    await check_accounts(context)

async def status_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    
    status_text = "🟢 Bot is idle" if not bot_running else "🟡 Check is running..."
    async with stats_lock:
        current_stats = dict(stats)
    
    message = f"<b>Bot Status</b>\n\n{status_text}\n\n"
    message += format_message(current_stats)
    
    await query.edit_message_text(text=message, parse_mode="HTML")

async def auto_check_job(context: ContextTypes.DEFAULT_TYPE):
    if not bot_running:
        await check_accounts(context)

# ---------------------------
# Health check endpoint for Railway
# ---------------------------
from aiohttp import web

async def health_check(request):
    return web.Response(text="Bot is running!")

def start_health_check():
    """Start a simple health check server"""
    app = web.Application()
    app.router.add_get('/health', health_check)
    
    port = int(os.environ.get("PORT", 8080))
    return web.AppRunner(app)

# ---------------------------
# Main
# ---------------------------
async def main():
    """Start the bot and health check server."""
    
    # Start health check server
    runner = start_health_check()
    await runner.setup()
    
    port = int(os.environ.get("PORT", 8080))
    site = web.TCPSite(runner, '0.0.0.0', port)
    await site.start()
    logger.info(f"Health check server running on port {port}")
    
    # Start Telegram bot
    application = Application.builder().token(TOKEN_BOT).build()

    application.add_handler(CommandHandler("start", start_command))
    application.add_handler(CallbackQueryHandler(manual_check_handler, pattern="manual_check"))
    application.add_handler(CallbackQueryHandler(status_handler, pattern="status"))

    # Schedule automatic checks
    job_queue = application.job_queue
    if job_queue:
        job_queue.run_repeating(auto_check_job, interval=CHECK_INTERVAL, first=10)

    logger.info("Starting Facebook Checker Bot on Railway...")
    await application.run_polling(allowed_updates=["message", "callback_query"])

if __name__ == "__main__":
    asyncio.run(main())