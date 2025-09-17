import asyncio
import csv
import threading
import time
from datetime import datetime

import requests
from acouchbase.cluster import Cluster as AsyncCluster
from couchbase.auth import PasswordAuthenticator
from couchbase.cluster import Cluster
from couchbase.exceptions import BucketAlreadyExistsException
from couchbase.management.buckets import BucketType, CreateBucketSettings

# -----------------------------
# Config Couchbase
# -----------------------------
COUCHBASE_HOST = "localhost"
USERNAME = "admin"
PASSWORD = "admin1234"
PORT = 8091

BATCH_SIZE = 1000
MAX_CONCURRENT_BATCHES = 10
CHUNK_SIZE = 10000

buckets_config = [
    {"name": "programs", "ram_quota_mb": 100},
    {"name": "users", "ram_quota_mb": 200},
    {"name": "viewing_logs", "ram_quota_mb": 3000},
    {"name": "channels", "ram_quota_mb": 100},
]


# -----------------------------
# Progress tracking
# -----------------------------
class ProgressTracker:
    def __init__(self):
        self.lock = threading.Lock()
        self.completed = 0
        self.total = 0
        self.start_time = None
        self.errors = 0
        self.error_details = []

    def start(self, total):
        self.total = total
        self.completed = 0
        self.start_time = time.time()
        print(f"Starting import of {total:,} records...")

    def update(self, batch_size):
        with self.lock:
            self.completed += batch_size
            if self.completed % (BATCH_SIZE * 10) == 0 or self.completed == self.total:
                elapsed = time.time() - (self.start_time or time.time())
                rate = self.completed / elapsed if elapsed > 0 else 0
                remaining = (self.total - self.completed) / rate if rate > 0 else 0
                print(
                    f"Progress: {self.completed:,}/{self.total:,} ({self.completed / self.total * 100:.1f}%) "
                    f"- Rate: {rate:.0f} docs/sec - ETA: {remaining:.0f}s - Errors: {self.errors}"
                )

    def add_error(self, error_msg, row_data=None):
        with self.lock:
            self.errors += 1
            if len(self.error_details) < 50:  # Keep only first 50 errors
                self.error_details.append({"error": str(error_msg), "row": row_data})

    def print_error_summary(self):
        print(f"\nError Summary: {self.errors} total errors")
        if self.error_details:
            print("First few errors:")
            for i, error in enumerate(self.error_details[:10]):
                print(f"  {i + 1}. {error['error']}")


# -----------------------------
# Helper functions
# -----------------------------
def count_csv_rows(file_path):
    """Count total rows in CSV file"""
    with open(file_path, encoding="utf-8") as f:
        return sum(1 for _ in f) - 1  # Subtract header


def wait_for_couchbase():
    url = f"http://{COUCHBASE_HOST}:{PORT}/pools/default"
    print("Waiting for Couchbase to be ready...")
    while True:
        try:
            r = requests.get(url, auth=(USERNAME, PASSWORD), timeout=5)
            if r.status_code == 200:
                print("Couchbase is ready!")
                return
        except Exception:
            pass
        time.sleep(2)


def create_buckets(cluster):
    mgr = cluster.buckets()
    for b in buckets_config:
        try:
            settings = CreateBucketSettings(
                name=b["name"],
                bucket_type=BucketType.COUCHBASE,
                ram_quota_mb=b["ram_quota_mb"],
                flush_enabled=True,
            )
            mgr.create_bucket(settings)
            print(f"Bucket '{b['name']}' created!")
        except BucketAlreadyExistsException:
            print(f"Bucket '{b['name']}' already exists.")
        except Exception as e:
            print(f"Error creating bucket '{b['name']}': {e}")


def flush_bucket(cluster, bucket_name):
    """Flush a bucket to remove all documents"""
    try:
        mgr = cluster.buckets()
        mgr.flush_bucket(bucket_name)
        print(f"Bucket '{bucket_name}' flushed successfully!")
        # Wait a moment for the flush to complete
        time.sleep(2)
    except Exception as e:
        print(f"Error flushing bucket '{bucket_name}': {e}")
        raise


def read_csv_in_chunks(file_path, chunk_size=CHUNK_SIZE, delimiter=";"):
    """Generator that yields chunks of CSV data"""
    with open(file_path, newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f, delimiter=delimiter)
        chunk = []
        for row in reader:
            chunk.append(row)
            if len(chunk) >= chunk_size:
                yield chunk
                chunk = []
        if chunk:  # Yield remaining rows
            yield chunk


async def bulk_upsert_batch(collection, documents, progress_tracker):
    """Async bulk upsert for a batch of documents"""
    tasks = []
    for key, doc in documents:
        tasks.append(collection.upsert(key, doc))

    try:
        await asyncio.gather(*tasks, return_exceptions=True)
        progress_tracker.update(len(documents))
    except Exception as e:
        print(f"Error in bulk upsert batch: {e}")
        # Fallback to individual upserts
        for key, doc in documents:
            try:
                await collection.upsert(key, doc)
            except Exception as individual_error:
                print(f"Error upserting document {key}: {individual_error}")
        progress_tracker.update(len(documents))


async def process_csv_chunk_async(collection, chunk, doc_processor, progress_tracker):
    """Process a chunk of CSV data asynchronously"""
    documents = []
    for row in chunk:
        try:
            key, doc = doc_processor(row)
            documents.append((key, doc))

            if len(documents) >= BATCH_SIZE:
                await bulk_upsert_batch(collection, documents, progress_tracker)
                documents = []
        except Exception as e:
            progress_tracker.add_error(f"Error processing row: {e}", row)
            # Continue processing other rows instead of losing them

    # Process remaining documents
    if documents:
        await bulk_upsert_batch(collection, documents, progress_tracker)


# -----------------------------
# Document processors
# -----------------------------
def process_program_row(row):
    """Process a single program row"""
    doc = {
        "type": "program",
        "pid": int(row["pid"]),
        "genre": row["genre"],
        "subgenre": row["subgenre"],
        "title": row.get("title", ""),
        "duration": int(row.get("duration", 0)),
    }
    key = f"program::{row['pid']}"
    return key, doc


def process_channel_row(row):
    """Process a single channel row"""
    doc = {
        "type": "channel",
        "id": int(row["id"]),
        "title": row["title"],
        "lag": int(row["lag"]),
        "category": "entertainment",
    }
    key = f"channel::{row['id']}"
    return key, doc


class UserProcessor:
    def __init__(self, preferences_file):
        # Load all preferences into memory for fast lookup
        self.preferences = {}
        with open(preferences_file, newline="", encoding="utf-8") as f:
            reader = csv.DictReader(f, delimiter=";")
            for row in reader:
                user_id = int(row["user"])
                self.preferences.setdefault(user_id, []).append(
                    {
                        "genre": None,
                        "seconds": int(row["seconds"]),
                        "preference": float(row["preference"]),
                    }
                )
        print(f"Loaded preferences for {len(self.preferences):,} users")

    def process_user_row(self, row):
        """Process a single user row"""
        user_id = int(row["user_id"])
        doc = {
            "type": "user",
            "user_id": user_id,
            "is_subscriber": row["is_subscriber"].lower() == "true",
            "gender": row["gender"],
            "year_of_birth": int(row["year_of_birth"]),
            "age": int(row["age"]),
            "age_class": int(row["age_class"]),
            "occupation": int(row["occupation"] or -1),
            "cultural_background": int(row["cultural_background"] or -1),
            "family": {
                "family_id": int(row["family_id"]),
                "fam_socio_economic_class": int(row["fam_socio_economic_class"]),
                "fam_city_size": int(row["fam_city_size"] or -1),
            },
            "preferences": self.preferences.get(user_id, []),
        }
        key = f"user::{user_id}"
        return key, doc


class ViewingLogProcessor:
    def __init__(self, sync_cluster):
        # Create synchronous collections for lookups
        self.programs_coll = sync_cluster.bucket("programs").default_collection()
        self.channels_coll = sync_cluster.bucket("channels").default_collection()
        self.users_coll = sync_cluster.bucket("users").default_collection()

        # Cache for frequently accessed documents
        self.program_cache = {}
        self.channel_cache = {}
        self.user_cache = {}

    def get_program(self, pid):
        """Get program with caching"""
        if pid not in self.program_cache:
            try:
                self.program_cache[pid] = self.programs_coll.get(
                    f"program::{pid}"
                ).content_as[dict]
            except Exception as e:
                print(f"Error getting program {pid}: {e}")
                return {
                    "pid": pid,
                    "genre": "unknown",
                    "subgenre": "unknown",
                    "title": "unknown",
                }
        return self.program_cache[pid]

    def get_channel(self, channel_id):
        """Get channel with caching"""
        if channel_id not in self.channel_cache:
            try:
                self.channel_cache[channel_id] = self.channels_coll.get(
                    f"channel::{channel_id}"
                ).content_as[dict]
            except Exception as e:
                print(f"Error getting channel {channel_id}: {e}")
                return {"id": channel_id, "title": "unknown", "lag": 0}
        return self.channel_cache[channel_id]

    def get_user(self, user_id):
        """Get user with caching"""
        if user_id not in self.user_cache:
            try:
                self.user_cache[user_id] = self.users_coll.get(
                    f"user::{user_id}"
                ).content_as[dict]
            except Exception as e:
                print(f"Error getting user {user_id}: {e}")
                return {
                    "user_id": user_id,
                    "is_subscriber": False,
                    "gender": "unknown",
                    "age_class": 0,
                }
        return self.user_cache[user_id]

    def process_viewing_log_row(self, row):
        """Process a single viewing log row"""
        try:
            pid = int(row["program_id"])
            channel_id = int(row["epg_channel_id"])
            user_id = int(row["user"])
            group_id = int(row["group_id"])
            log_id = int(row["id"])
        except (ValueError, KeyError) as e:
            raise ValueError(f"Invalid numeric values in row: {e}")

        # Get denormalized data
        program = self.get_program(pid)
        channel = self.get_channel(channel_id)
        user = self.get_user(user_id)

        try:
            starttime = datetime.fromisoformat(row["starttime"])
            endtime = datetime.fromisoformat(row["endtime"])
            duration = int((endtime - starttime).total_seconds())
        except (ValueError, KeyError) as e:
            raise ValueError(f"Invalid datetime values in row: {e}")

        doc = {
            "type": "viewing_log",
            "id": log_id,
            "starttime": row["starttime"],
            "endtime": row["endtime"],
            "time_slot": row["time_slot"],
            "day_of_week": row["day_of_week"],
            "duration_seconds": duration,
            "program": program,
            "channel": channel,
            "user": {
                "user_id": user["user_id"],
                "is_subscriber": user["is_subscriber"],
                "gender": user["gender"],
                "age_class": user["age_class"],
            },
            "viewing_group": {
                "group_id": group_id,
                "group_size": 1,
                "user_ids": [user_id],
            },
        }

        date_part = starttime.strftime("%Y-%m-%d")
        key = f"vlog::{date_part}::{pid}::{group_id}::{log_id}"
        return key, doc


# -----------------------------
# Async import functions
# -----------------------------
async def import_programs_async(file_path, async_cluster):
    """Import programs using async operations"""
    collection = async_cluster.bucket("programs").default_collection()
    progress_tracker = ProgressTracker()

    # Count total rows first
    total_rows = count_csv_rows(file_path)
    progress_tracker.start(total_rows)

    # Process in chunks
    semaphore = asyncio.Semaphore(MAX_CONCURRENT_BATCHES)
    tasks = []

    for chunk in read_csv_in_chunks(file_path):

        async def process_chunk(chunk=chunk):
            async with semaphore:
                await process_csv_chunk_async(
                    collection, chunk, process_program_row, progress_tracker
                )

        tasks.append(process_chunk())

    await asyncio.gather(*tasks)
    print(f"Programs import completed: {progress_tracker.completed:,} records")


async def import_channels_async(file_path, async_cluster):
    """Import channels using async operations"""
    collection = async_cluster.bucket("channels").default_collection()
    progress_tracker = ProgressTracker()

    total_rows = count_csv_rows(file_path)
    progress_tracker.start(total_rows)

    semaphore = asyncio.Semaphore(MAX_CONCURRENT_BATCHES)
    tasks = []

    for chunk in read_csv_in_chunks(file_path):

        async def process_chunk(chunk=chunk):
            async with semaphore:
                await process_csv_chunk_async(
                    collection, chunk, process_channel_row, progress_tracker
                )

        tasks.append(process_chunk())

    await asyncio.gather(*tasks)
    print(f"Channels import completed: {progress_tracker.completed:,} records")


async def import_users_async(user_file, pref_file, async_cluster):
    """Import users using async operations"""
    collection = async_cluster.bucket("users").default_collection()
    progress_tracker = ProgressTracker()

    # Initialize user processor with preferences
    user_processor = UserProcessor(pref_file)

    total_rows = count_csv_rows(user_file)
    progress_tracker.start(total_rows)

    semaphore = asyncio.Semaphore(MAX_CONCURRENT_BATCHES)
    tasks = []

    for chunk in read_csv_in_chunks(user_file):

        async def process_chunk(chunk=chunk):
            async with semaphore:
                await process_csv_chunk_async(
                    collection, chunk, user_processor.process_user_row, progress_tracker
                )

        tasks.append(process_chunk())

    await asyncio.gather(*tasks)
    print(f"Users import completed: {progress_tracker.completed:,} records")


async def import_viewing_logs_async(file_path, async_cluster, sync_cluster):
    """Import viewing logs using async operations"""
    collection = async_cluster.bucket("viewing_logs").default_collection()
    progress_tracker = ProgressTracker()

    # Initialize viewing log processor
    viewing_processor = ViewingLogProcessor(sync_cluster)

    total_rows = count_csv_rows(file_path)
    progress_tracker.start(total_rows)

    semaphore = asyncio.Semaphore(MAX_CONCURRENT_BATCHES)
    tasks = []

    for chunk in read_csv_in_chunks(file_path):

        async def process_chunk(chunk=chunk):
            async with semaphore:
                await process_csv_chunk_async(
                    collection,
                    chunk,
                    viewing_processor.process_viewing_log_row,
                    progress_tracker,
                )

        tasks.append(process_chunk())

    await asyncio.gather(*tasks)
    progress_tracker.print_error_summary()
    print(f"Viewing logs import completed: {progress_tracker.completed:,} records")


# -----------------------------
# Main async function
# -----------------------------
async def main():
    print("🚀 Starting optimized Couchbase import")
    start_time = time.time()

    wait_for_couchbase()

    # Create synchronous cluster for bucket management and lookups
    sync_cluster = Cluster(
        f"couchbase://{COUCHBASE_HOST}",
        authenticator=PasswordAuthenticator(USERNAME, PASSWORD),
    )

    # Create buckets
    print("Creating buckets...")
    create_buckets(sync_cluster)

    print("Waiting for buckets to be ready...")
    await asyncio.sleep(5)

    # Create async cluster for bulk operations
    async_cluster = AsyncCluster(
        f"couchbase://{COUCHBASE_HOST}",
        authenticator=PasswordAuthenticator(USERNAME, PASSWORD),
    )

    print("\n📦 Importing programs...")
    await import_programs_async("auditel/epg_programs.csv", async_cluster)

    print("\n📺 Importing channels...")
    await import_channels_async("auditel/epg_channels.csv", async_cluster)

    print("\n👥 Importing users...")
    await import_users_async(
        "auditel/user_demographic_features.csv",
        "auditel/user_preferences.csv",
        async_cluster,
    )

    print("\n📊 Importing viewing logs...")
    await import_viewing_logs_async(
        "auditel/log2_3min_groups_clean_timeslot_wdwe.csv", async_cluster, sync_cluster
    )

    total_time = time.time() - start_time
    print(f"\n✅ Import completed successfully in {total_time:.1f} seconds!")


# -----------------------------
# Entry point
# -----------------------------
if __name__ == "__main__":
    asyncio.run(main())
