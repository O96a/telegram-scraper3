import os
import re
import time
import json
import asyncio
import logging
import hashlib
from datetime import datetime
from emoji import replace_emoji
from telethon.sync import TelegramClient
from telethon.tl.functions.messages import GetHistoryRequest
from telethon.errors.rpcerrorlist import FloodWaitError

# === CONFIGURATION ===
API_ID = '26910222'
API_HASH = 'b692148af5a85654fc239830a0d991de'
SESSION_NAME = 'scraper_session1'
OUTPUT_DIR = 'scraped_texts'
CHANNELS_FILE = 'tele-channels.txt'
PROGRESS_FILE = 'progress.json'
SCRAPE_INTERVAL = 3600
LOG_FILE = 'scraper.log'
MAX_MESSAGES_PER_BATCH = 100

# === LOGGING ===
logging.basicConfig(filename=LOG_FILE, level=logging.INFO, format='%(asctime)s - %(message)s')

# === TEXT CLEANING ===
def clean_arabic_text(text):
    text = replace_emoji(text, replace='')
    text = re.sub(r'http\S+|@\w+|#\w+', '', text)
    text = re.sub(r'[^\u0600-\u06FF\s]', '', text)
    text = re.sub(r'\s+', ' ', text)
    return text.strip()

# === LOAD CHANNEL LIST ===
def load_channels():
    if not os.path.exists(CHANNELS_FILE):
        print(f"Missing {CHANNELS_FILE}. Please create it and list channels to scrape.")
        exit(1)
    with open(CHANNELS_FILE, 'r', encoding='utf-8') as f:
        return [line.strip() for line in f if line.strip()]

# === PROGRESS MANAGEMENT ===
def load_progress():
    if os.path.exists(PROGRESS_FILE):
        with open(PROGRESS_FILE, 'r', encoding='utf-8') as f:
            return json.load(f)
    return {}

def save_progress(progress_data):
    with open(PROGRESS_FILE, 'w', encoding='utf-8') as f:
        json.dump(progress_data, f, indent=2)

# === HASHING FOR DEDUPLICATION ===
def get_message_hash(text):
    return hashlib.md5(text.encode('utf-8')).hexdigest()

# === SCRAPER FOR ONE CHANNEL ===
async def scrape_channel(client, channel_username, progress_data):
    try:
        entity = await client.get_entity(channel_username)
    except Exception as e:
        print(f"[ERROR] Cannot access {channel_username}: {e}")
        return 0, 0, 0

    file_path = os.path.join(OUTPUT_DIR, f"{channel_username}.txt")
    hash_set = set()

    if os.path.exists(file_path):
        with open(file_path, 'r', encoding='utf-8') as f:
            for line in f:
                hash_set.add(get_message_hash(line.strip()))

    # Start from 0 to get the latest messages first
    offset_id = 0
    total_words = 0
    total_new_messages = 0
    total_batches = 0
    start_time = time.time()
    consecutive_empty_batches = 0  # Track consecutive batches with no new messages

    print(f"\n📡 Scraping: {channel_username}")
    print("-" * 60)

    while True:
        try:
            history = await client(GetHistoryRequest(
                peer=entity,
                offset_id=offset_id,
                offset_date=None,
                add_offset=0,
                limit=MAX_MESSAGES_PER_BATCH,
                max_id=0,
                min_id=0,
                hash=0
            ))

            messages = history.messages
            if not messages:
                break

            new_lines = []
            for msg in messages:
                if not msg.message:
                    continue
                text = clean_arabic_text(msg.message)
                if not text:
                    continue
                msg_hash = get_message_hash(text)
                if msg_hash not in hash_set:
                    hash_set.add(msg_hash)
                    new_lines.append(text)
                    total_words += len(text.split())
                    total_new_messages += 1

            # Check if we found any new messages in this batch
            if len(new_lines) == 0:
                consecutive_empty_batches += 1
                # If we've had 3 consecutive batches with no new messages, stop
                if consecutive_empty_batches >= 3:
                    print(f"  ▪ No new messages found in last {consecutive_empty_batches} batches. Stopping.")
                    break
            else:
                consecutive_empty_batches = 0  # Reset counter if we found new messages

            if new_lines:
                with open(file_path, 'a', encoding='utf-8') as f:
                    for line in new_lines:
                        f.write(line + '\n')

            # Update offset_id to continue from the oldest message in this batch
            offset_id = messages[-1].id
            
            total_batches += 1
            print(f"  ▪ Batch {total_batches}: +{len(new_lines)} new | Total: {total_new_messages} msgs, {total_words} words")

            await asyncio.sleep(1)

        except FloodWaitError as e:
            print(f"[FLOOD] Sleeping for {e.seconds} seconds...")
            time.sleep(e.seconds)
        except Exception as e:
            print(f"[ERROR] While scraping {channel_username}: {e}")
            break

    elapsed = time.time() - start_time
    print(f"✅ Finished: {channel_username}")
    print(f"   Messages: {total_new_messages}, Words: {total_words}, Time: {elapsed:.1f}s\n")
    return total_new_messages, total_words, elapsed

# === MAIN LOOP ===
async def run_scraper():
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    progress_data = load_progress()

    client = TelegramClient(SESSION_NAME, API_ID, API_HASH)
    await client.start()
    print("[INFO] Scraper session started...\n")

    channels = load_channels()
    print(f"[INFO] Loaded {len(channels)} channels from '{CHANNELS_FILE}'")

    while True:
        print("\n" + "=" * 60)
        now = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        print(f"[{now}] Starting scraping session...\n")

        grand_total_messages = 0
        grand_total_words = 0
        grand_total_time = 0

        for ch in channels:
            msgs, words, elapsed = await scrape_channel(client, ch, progress_data)
            grand_total_messages += msgs
            grand_total_words += words
            grand_total_time += elapsed

        print("=" * 60)
        print("📊 SESSION SUMMARY")
        print(f"Total New Messages: {grand_total_messages}")
        print(f"Total Words Added : {grand_total_words}")
        print(f"Total Time Taken  : {grand_total_time:.1f} seconds")
        print(f"Next run scheduled in {SCRAPE_INTERVAL // 60} minutes...")
        print("=" * 60 + "\n")

        await asyncio.sleep(SCRAPE_INTERVAL)

# === RUN ===
if __name__ == "__main__":
    try:
        asyncio.run(run_scraper())
    except KeyboardInterrupt:
        print("\n[INFO] Scraper stopped by user.")
