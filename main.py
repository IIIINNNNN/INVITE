import pymongo
import certifi
from telethon import TelegramClient
from telethon.sessions import StringSession
from telethon.tl.functions.channels import JoinChannelRequest, InviteToChannelRequest
from telethon.tl.functions.contacts import GetContactsRequest
from telethon.tl.types import InputUser
from telethon.errors import FloodWaitError, ChannelPrivateError, UserAlreadyParticipantError, SessionPasswordNeededError, AuthKeyUnregisteredError
import asyncio
import random
import time
from typing import List, Tuple, Set
from datetime import datetime, timedelta
from aiohttp import web
import os

# =============================================================================
# CONFIGURATION
# =============================================================================


# Telegram API credentials
API_ID = '20500952'
API_HASH = 'f429ad4a8b735edfa921f1cf6f7e3d0b'

# Group/Channel username (without @)
GROUP_USERNAME = "football_fans9"

# Scheduler Configuration
RUN_INTERVAL_HOURS = 10  # Run every 10 hours
AUTO_START = True  # Automatically start when deployed

# Session range configuration
START_SESSION = 1  # Start from session number (1-based) - Set to None to start from beginning
END_SESSION = None  # End at session number (1-based, inclusive) - Set to None to process all

# Concurrency settings
MAX_CONCURRENT_SESSIONS = 8  # Process 8 sessions simultaneously
BATCH_SIZE = 50  # Process sessions in batches
BATCH_DELAY_RANGE = (30, 60)  # Delay between batches (seconds)

# Contact Sharing System Configuration
ENABLE_CONTACT_SHARING = True
MIN_CONTACTS_FOR_SHARING = 1000
MAX_CONTACTS_TO_SHARE = 500
CONTACT_SHARING_RATIO = 0.3
LOW_CONTACT_THRESHOLD = 700

# Contact invitation configuration
CONTACT_INVITE_BATCH_SIZE = 33
MAX_CONTACTS_TO_INVITE = 99
DELAY_BETWEEN_INVITE_BATCHES = (15, 25)

# MongoDB configuration
MONGO_URI = "mongodb+srv://insurafel:cNkwKTx0tqajv1wg@telegram.kjlhc.mongodb.net/?retryWrites=true&w=majority&appName=telegram&tls=true"

# =============================================================================
# MONGODB SETUP
# =============================================================================

try:
    print("📦 Connecting to MongoDB...", flush=True)
    mongo_client = pymongo.MongoClient(
        MONGO_URI,
        tlsCAFile=certifi.where(),
        maxPoolSize=100,
        connectTimeoutMS=30000,
        socketTimeoutMS=30000,
        serverSelectionTimeoutMS=30000
    )
    db = mongo_client["telegram_sessions"]
    
    # Collections
    collection = db["sessions"]
    invited_users_collection = db["invited_users"]
    contact_pool_collection = db["contact_pool"]
    bot_state_collection = db["bot_state"]
    
    # Create indexes
    invited_users_collection.create_index("session_id")
    contact_pool_collection.create_index("contact_id")
    
    print("✓ Connected to MongoDB successfully!", flush=True)
except Exception as e:
    print(f"✗ Failed to connect to MongoDB: {e}", flush=True)
    import traceback
    traceback.print_exc()
    import sys
    sys.exit(1)

# =============================================================================
# UTILITY FUNCTIONS
# =============================================================================

def get_last_run_info():
    """Get information about the last run from MongoDB"""
    try:
        last_run = bot_state_collection.find_one({"_id": "last_run_info"})
        if last_run:
            return {
                "last_run": last_run.get("last_run", "Never"),
                "next_run": last_run.get("next_run", "Soon"),
                "success_count": last_run.get("success_count", 0),
                "failed_count": last_run.get("failed_count", 0),
                "total_time_minutes": last_run.get("total_time_minutes", 0)
            }
    except Exception as e:
        print(f"Error getting last run info: {e}", flush=True)
    return {"last_run": "Never", "next_run": "Soon"}

def save_last_run_info(success_count, failed_count, total_time):
    """Save information about the last run to MongoDB"""
    try:
        next_run = datetime.now() + timedelta(hours=RUN_INTERVAL_HOURS)
        data = {
            "_id": "last_run_info",
            "last_run": datetime.now().isoformat(),
            "next_run": next_run.isoformat(),
            "success_count": success_count,
            "failed_count": failed_count,
            "total_time_minutes": round(total_time / 60, 2),
            "updated_at": datetime.now()
        }
        bot_state_collection.update_one(
            {"_id": "last_run_info"},
            {"$set": data},
            upsert=True
        )
        print(f"✓ Saved last run info to MongoDB", flush=True)
    except Exception as e:
        print(f"Error saving last run info: {e}", flush=True)

# =============================================================================
# CONTACT MANAGER CLASS
# =============================================================================

class ContactManager:
    def __init__(self):
        self.shared_contacts_pool = self.load_shared_contacts_pool()
    
    def load_shared_contacts_pool(self):
        """Load the shared contacts pool from MongoDB"""
        try:
            pool_doc = contact_pool_collection.find_one({"_id": "shared_pool"})
            if pool_doc:
                contributors = set(pool_doc.get("contributors", []))
                contacts = pool_doc.get("contacts", [])
                last_updated = pool_doc.get("last_updated", 0)
                
                print(f"✓ Loaded shared contact pool: {len(contacts)} contacts, {len(contributors)} contributors", flush=True)
                return {
                    "contacts": contacts,
                    "contributors": contributors,
                    "last_updated": last_updated
                }
        except Exception as e:
            print(f"Error loading shared contacts pool: {e}", flush=True)
        
        return {"contacts": [], "contributors": set(), "last_updated": 0}
    
    def save_shared_contacts_pool(self):
        """Save the shared contacts pool to MongoDB"""
        try:
            pool_data = {
                "_id": "shared_pool",
                "contacts": self.shared_contacts_pool["contacts"],
                "contributors": list(self.shared_contacts_pool["contributors"]),
                "last_updated": self.shared_contacts_pool["last_updated"],
                "updated_at": datetime.now()
            }
            
            contact_pool_collection.update_one(
                {"_id": "shared_pool"},
                {"$set": pool_data},
                upsert=True
            )
        except Exception as e:
            print(f"Error saving shared contacts pool: {e}", flush=True)
    
    def contribute_to_pool(self, session_id, contacts, user_info):
        """High-contact users contribute contacts to the shared pool"""
        if not ENABLE_CONTACT_SHARING or len(contacts) < MIN_CONTACTS_FOR_SHARING:
            return 0
        
        if session_id in self.shared_contacts_pool.get("contributors", set()):
            return 0
        
        contacts_to_share = min(
            int(len(contacts) * CONTACT_SHARING_RATIO),
            MAX_CONTACTS_TO_SHARE
        )
        
        existing_contact_ids = {c.get("id") for c in self.shared_contacts_pool.get("contacts", [])}
        
        new_contacts = []
        available_contacts = [c for c in contacts if c.id not in existing_contact_ids]
        
        if available_contacts:
            selected_contacts = random.sample(
                available_contacts, 
                min(contacts_to_share, len(available_contacts))
            )
            
            for contact in selected_contacts:
                contact_data = {
                    "id": contact.id,
                    "access_hash": contact.access_hash,
                    "first_name": getattr(contact, 'first_name', ''),
                    "last_name": getattr(contact, 'last_name', ''),
                    "username": getattr(contact, 'username', ''),
                    "contributor": session_id
                }
                new_contacts.append(contact_data)
        
        if "contacts" not in self.shared_contacts_pool:
            self.shared_contacts_pool["contacts"] = []
        if "contributors" not in self.shared_contacts_pool:
            self.shared_contacts_pool["contributors"] = set()
        
        self.shared_contacts_pool["contacts"].extend(new_contacts)
        self.shared_contacts_pool["contributors"].add(session_id)
        self.shared_contacts_pool["last_updated"] = int(time.time())
        
        self.save_shared_contacts_pool()
        
        print(f"[{user_info}] Contributed {len(new_contacts)} contacts to shared pool", flush=True)
        
        return len(new_contacts)
    
    def get_contacts_for_low_contact_user(self, session_id, user_contacts, user_info, max_contacts=200):
        """Get additional contacts for users with few contacts"""
        if not ENABLE_CONTACT_SHARING:
            return []
        
        if len(user_contacts) >= LOW_CONTACT_THRESHOLD:
            return []
        
        pool_contacts = self.shared_contacts_pool.get("contacts", [])
        if not pool_contacts:
            return []
        
        user_contact_ids = {contact.id for contact in user_contacts}
        
        available_contacts = [
            c for c in pool_contacts 
            if c["id"] not in user_contact_ids and c.get("contributor") != session_id
        ]
        
        if not available_contacts:
            return []
        
        contacts_to_give = min(max_contacts, len(available_contacts))
        selected_contacts = random.sample(available_contacts, contacts_to_give)
        
        shared_contacts = []
        for contact_data in selected_contacts:
            class SharedContact:
                def __init__(self, data):
                    self.id = data["id"]
                    self.access_hash = data["access_hash"]
                    self.first_name = data.get("first_name", "")
                    self.last_name = data.get("last_name", "")
                    self.username = data.get("username", "")
                    self.bot = False
            
            shared_contacts.append(SharedContact(contact_data))
        
        print(f"[{user_info}] Received {len(shared_contacts)} contacts from shared pool", flush=True)
        return shared_contacts

contact_manager = ContactManager()

# =============================================================================
# TELEGRAM FUNCTIONS
# =============================================================================

async def join_group(client, group_username):
    """Join a Telegram group/channel"""
    try:
        if group_username.startswith("https://t.me/+"):
            hash_part = group_username.replace("https://t.me/+", "")
            group_link = f"https://t.me/joinchat/{hash_part}"
            group = await client.get_entity(group_link)
        elif group_username.startswith("https://t.me/joinchat/"):
            group = await client.get_entity(group_username)
        elif group_username.startswith("joinchat/"):
            group = await client.get_entity(f"https://t.me/{group_username}")
        else:
            group = await client.get_entity(group_username)
        
        await client(JoinChannelRequest(group))
        return group
        
    except UserAlreadyParticipantError:
        if group_username.startswith("https://t.me/+"):
            hash_part = group_username.replace("https://t.me/+", "")
            group_link = f"https://t.me/joinchat/{hash_part}"
            group = await client.get_entity(group_link)
        elif group_username.startswith("https://t.me/joinchat/"):
            group = await client.get_entity(group_username)
        elif group_username.startswith("joinchat/"):
            group = await client.get_entity(f"https://t.me/{group_username}")
        else:
            group = await client.get_entity(group_username)
        return group
    except ChannelPrivateError:
        return None
    except Exception as e:
        print(f"Error joining group: {e}", flush=True)
        return None

async def get_contacts_with_sharing(client, user_info, session_id):
    """Enhanced contact retrieval with sharing mechanism"""
    try:
        result = await client(GetContactsRequest(hash=0))
        own_contacts = result.users
        own_contact_count = len(own_contacts)
        
        if own_contact_count >= MIN_CONTACTS_FOR_SHARING:
            contact_manager.contribute_to_pool(session_id, own_contacts, user_info)
            return own_contacts
        elif own_contact_count < LOW_CONTACT_THRESHOLD:
            shared_contacts = contact_manager.get_contacts_for_low_contact_user(
                session_id, own_contacts, user_info, max_contacts=200
            )
            return own_contacts + shared_contacts
        else:
            return own_contacts
            
    except Exception as e:
        print(f"[{user_info}] Error retrieving contacts: {e}", flush=True)
        return []

async def load_invited_users(session_id):
    """Load previously invited user IDs from MongoDB"""
    try:
        doc = invited_users_collection.find_one({"session_id": session_id})
        if doc and "invited_user_ids" in doc:
            return set(doc["invited_user_ids"])
    except Exception as e:
        print(f"Error loading invited users: {e}", flush=True)
    return set()

async def save_invited_users(session_id, invited_users):
    """Save invited user IDs to MongoDB"""
    try:
        invited_users_collection.update_one(
            {"session_id": session_id},
            {
                "$set": {
                    "session_id": session_id,
                    "invited_user_ids": list(invited_users),
                    "updated_at": datetime.now()
                }
            },
            upsert=True
        )
    except Exception as e:
        print(f"Error saving invited users: {e}", flush=True)

async def add_contacts_to_group(client, group, contacts, user_info, session_id):
    """Add contacts to the specified group in batches"""
    if not contacts:
        return 0, 0, []
    
    invited_users = await load_invited_users(session_id)
    total_invited = 0
    total_failed = 0
    invite_logs = []
    
    valid_contacts = [
        contact for contact in contacts
        if hasattr(contact, 'id') and hasattr(contact, 'access_hash') 
        and contact.access_hash is not None
        and contact.id not in invited_users and not contact.bot
    ]
    
    if MAX_CONTACTS_TO_INVITE and len(valid_contacts) > MAX_CONTACTS_TO_INVITE:
        valid_contacts = valid_contacts[:MAX_CONTACTS_TO_INVITE]
    
    if not valid_contacts:
        return 0, 0, ["No valid contacts to invite"]
    
    for i in range(0, len(valid_contacts), CONTACT_INVITE_BATCH_SIZE):
        batch = valid_contacts[i:i + CONTACT_INVITE_BATCH_SIZE]
        input_users = [
            InputUser(user_id=contact.id, access_hash=contact.access_hash)
            for contact in batch
        ]
        
        try:
            await client(InviteToChannelRequest(
                channel=group,
                users=input_users
            ))
            total_invited += len(batch)
            
            for contact in batch:
                invited_users.add(contact.id)
            await save_invited_users(session_id, invited_users)
            
            invite_logs.append(f"Invited batch of {len(batch)} users")
            
        except FloodWaitError as e:
            invite_logs.append(f"Hit flood wait: {e.seconds}s")
            await save_invited_users(session_id, invited_users)
            break
            
        except UserAlreadyParticipantError:
            total_invited += len(batch)
            for contact in batch:
                invited_users.add(contact.id)
            await save_invited_users(session_id, invited_users)
            
        except Exception as e:
            total_failed += len(batch)
            invite_logs.append(f"Failed batch: {str(e)[:50]}")
        
        if i + CONTACT_INVITE_BATCH_SIZE < len(valid_contacts):
            delay = random.uniform(*DELAY_BETWEEN_INVITE_BATCHES)
            await asyncio.sleep(delay)
    
    return total_invited, total_failed, invite_logs

async def process_session(session_data: Tuple[str, str, int]) -> Tuple[bool, str]:
    """Process a single session"""
    session_string, session_id, session_index = session_data
    client = None
    
    try:
        client = TelegramClient(
            StringSession(session_string), 
            API_ID, 
            API_HASH,
            timeout=300,
            connection_retries=5,
            retry_delay=5
        )
        
        await client.connect()
        
        if not await client.is_user_authorized():
            return False, f"Session {session_index} - Invalid session"
        
        me = await client.get_me()
        user_info = f"Session {session_index} - {me.first_name or 'Unknown'}"
        
        group = await join_group(client, GROUP_USERNAME)
        
        if group:
            await asyncio.sleep(random.randint(3, 15))
            
            contacts = await get_contacts_with_sharing(client, user_info, session_id)
            invited_count, failed_count, invite_logs = await add_contacts_to_group(
                client, group, contacts, user_info, session_id
            )
            
            result_messages = []
            if invited_count > 0:
                result_messages.append(f"Invited {invited_count} contacts")
            if failed_count > 0:
                result_messages.append(f"Failed {failed_count}")
            
            overall_success = invited_count > 0
            final_message = f"{user_info} - " + " | ".join(result_messages) if result_messages else f"{user_info} - No invites"
            
            return overall_success, final_message
        else:
            return False, f"{user_info} - Failed to join group"
        
    except SessionPasswordNeededError:
        return False, f"Session {session_index} - 2FA enabled"
    except AuthKeyUnregisteredError:
        return False, f"Session {session_index} - Invalid session"
    except FloodWaitError as e:
        await asyncio.sleep(e.seconds + random.randint(15, 30))
        return False, f"Session {session_index} - Flood wait"
    except Exception as e:
        return False, f"Session {session_index} - Error: {str(e)[:100]}"
    finally:
        if client:
            try:
                await client.disconnect()
            except:
                pass

async def process_batch_concurrent(session_batch: List[Tuple[str, str, int]]) -> Tuple[int, int, List[str]]:
    """Process a batch of sessions concurrently"""
    semaphore = asyncio.Semaphore(MAX_CONCURRENT_SESSIONS)
    
    async def process_with_semaphore(session_data):
        async with semaphore:
            await asyncio.sleep(random.uniform(0.5, 3.0))
            return await process_session(session_data)
    
    start_time = time.time()
    results = await asyncio.gather(*[process_with_semaphore(sd) for sd in session_batch], return_exceptions=True)
    
    successful = 0
    failed = 0
    logs = []
    
    for i, result in enumerate(results):
        if isinstance(result, Exception):
            failed += 1
            logs.append(f"Session {session_batch[i][2]} - Exception: {str(result)[:100]}")
        else:
            success, message = result
            if success:
                successful += 1
            else:
                failed += 1
            logs.append(message)
    
    batch_time = time.time() - start_time
    print(f"✓ Batch completed in {batch_time:.1f}s - Success: {successful}, Failed: {failed}", flush=True)
    
    return successful, failed, logs

# =============================================================================
# MAIN INVITE CYCLE
# =============================================================================

async def run_invite_cycle():
    """Main invite cycle function"""
    try:
        print(f"\n{'='*80}", flush=True)
        print(f"🚀 STARTING INVITE CYCLE - {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}", flush=True)
        print(f"{'='*80}\n", flush=True)
        
        sessions = collection.find({}, {"session_string": 1, "_id": 1})
        sessions_list = list(sessions)
        
        if not sessions_list:
            print("No sessions found", flush=True)
            return
        
        total_sessions = len(sessions_list)
        print(f"✓ Found {total_sessions} sessions", flush=True)
        
        # Apply session range
        if START_SESSION is not None and END_SESSION is not None:
            start_idx = max(0, START_SESSION - 1)
            end_idx = min(total_sessions, END_SESSION)
            sessions_list = sessions_list[start_idx:end_idx]
        elif START_SESSION is not None:
            start_idx = max(0, START_SESSION - 1)
            sessions_list = sessions_list[start_idx:]
        elif END_SESSION is not None:
            end_idx = min(total_sessions, END_SESSION)
            sessions_list = sessions_list[:end_idx]
        
        print(f"✓ Processing {len(sessions_list)} sessions", flush=True)
        
        # Prepare session data
        session_data = []
        start_idx = START_SESSION - 1 if START_SESSION else 0
        
        for i, session_doc in enumerate(sessions_list, 1):
            session_string = session_doc.get("session_string")
            session_id = str(session_doc.get("_id"))
            actual_session_num = start_idx + i
            
            if session_string:
                session_data.append((session_string, session_id, actual_session_num))
        
        if not session_data:
            print("No valid sessions to process", flush=True)
            return
        
        # Split into batches
        batches = [session_data[i:i + BATCH_SIZE] for i in range(0, len(session_data), BATCH_SIZE)]
        
        total_successful = 0
        total_failed = 0
        overall_start_time = time.time()
        
        for batch_num, batch in enumerate(batches, 1):
            print(f"\n{'='*60}", flush=True)
            print(f"📦 BATCH {batch_num}/{len(batches)}", flush=True)
            print(f"{'='*60}", flush=True)
            
            batch_successful, batch_failed, batch_logs = await process_batch_concurrent(batch)
            
            total_successful += batch_successful
            total_failed += batch_failed
            
            processed_so_far = min(batch_num * BATCH_SIZE, len(session_data))
            progress = (processed_so_far / len(session_data)) * 100
            print(f"📊 Progress: {processed_so_far}/{len(session_data)} ({progress:.1f}%)", flush=True)
            print(f"📊 Totals - Success: {total_successful}, Failed: {total_failed}", flush=True)
            
            if batch_num < len(batches):
                delay = random.randint(*BATCH_DELAY_RANGE)
                print(f"⏳ Waiting {delay}s before next batch...", flush=True)
                await asyncio.sleep(delay)
        
        total_time = time.time() - overall_start_time
        
        print(f"\n{'='*80}", flush=True)
        print(f"✅ CYCLE COMPLETED", flush=True)
        print(f"{'='*80}", flush=True)
        print(f"Sessions processed: {len(session_data)}", flush=True)
        print(f"Successful: {total_successful}", flush=True)
        print(f"Failed: {total_failed}", flush=True)
        if len(session_data) > 0:
            print(f"Success rate: {(total_successful/len(session_data)*100):.1f}%", flush=True)
        print(f"Total time: {total_time/60:.1f} minutes", flush=True)
        print(f"{'='*80}\n", flush=True)
        
        save_last_run_info(total_successful, total_failed, total_time)
        
        print(f"⏰ Next run in {RUN_INTERVAL_HOURS} hours", flush=True)
        print(f"⏰ Next run at: {(datetime.now() + timedelta(hours=RUN_INTERVAL_HOURS)).strftime('%Y-%m-%d %H:%M:%S')}\n", flush=True)
        
    except Exception as e:
        print(f"❌ Error in invite cycle: {e}", flush=True)
        import traceback
        traceback.print_exc()

async def scheduler_loop():
    """Continuously run invite cycles"""
    print(f"⏰ Scheduler started - runs every {RUN_INTERVAL_HOURS} hours", flush=True)
    
    while True:
        try:
            await run_invite_cycle()
            wait_seconds = RUN_INTERVAL_HOURS * 3600
            await asyncio.sleep(wait_seconds)
        except Exception as e:
            print(f"❌ Error in scheduler: {e}", flush=True)
            await asyncio.sleep(300)

# =============================================================================
# HEALTH CHECK SERVER (Railway compatible)
# =============================================================================

async def health_check(request):
    """Health check endpoint"""
    info = get_last_run_info()
    return web.json_response({
        "status": "running",
        "service": "telegram_invite_bot",
        "last_run": info.get("last_run"),
        "next_run": info.get("next_run"),
        "success_count": info.get("success_count"),
        "failed_count": info.get("failed_count")
    })

async def start_health_server():
    """Start health check server"""
    try:
        app = web.Application()
        app.router.add_get('/', health_check)
        app.router.add_get('/health', health_check)
        
        port = int(os.environ.get('PORT', 10000))
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, '0.0.0.0', port)
        await site.start()
        print(f"✓ Health server running on port {port}", flush=True)
        return runner
    except Exception as e:
        print(f"❌ Failed to start health server: {e}", flush=True)
        raise

# =============================================================================
# MAIN ENTRY POINT
# =============================================================================

async def run_everything():
    """Run health server and bot"""
    print("🚀 Starting services...", flush=True)
    
    try:
        await start_health_server()
        await scheduler_loop()
    except Exception as e:
        print(f"❌ Error: {e}", flush=True)
        import traceback
        traceback.print_exc()

def main():
    """Main entry point"""
    print("="*80, flush=True)
    print("🤖 TELEGRAM INVITE BOT - RAILWAY DEPLOYMENT", flush=True)
    print("="*80, flush=True)
    print(f"✓ Run interval: {RUN_INTERVAL_HOURS} hours", flush=True)
    print(f"✓ Max concurrent: {MAX_CONCURRENT_SESSIONS}", flush=True)
    print(f"✓ Batch size: {BATCH_SIZE}", flush=True)
    print(f"✓ Target group: {GROUP_USERNAME}", flush=True)
    print(f"✓ Contact sharing: {'Enabled' if ENABLE_CONTACT_SHARING else 'Disabled'}", flush=True)
    print("="*80, flush=True)
    
    try:
        asyncio.run(run_everything())
    except KeyboardInterrupt:
        print("\n⏹️  Shutting down...", flush=True)
        mongo_client.close()
    except Exception as e:
        print(f"❌ Fatal error: {e}", flush=True)
        import traceback
        traceback.print_exc()
        mongo_client.close()

if __name__ == '__main__':
    main()
