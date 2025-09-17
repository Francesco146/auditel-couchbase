import asyncio
import csv
import logging
import os
import sys
import time
from datetime import datetime

import colorlog
import requests
from acouchbase.cluster import Cluster as AsyncCluster
from couchbase.auth import PasswordAuthenticator
from couchbase.cluster import Cluster
from couchbase.exceptions import BucketAlreadyExistsException
from couchbase.management.buckets import BucketType, CreateBucketSettings
from tqdm import tqdm
from tqdm.asyncio import tqdm as atqdm


def is_docker_environment():
    """Detect if running in a Docker container"""
    if os.environ.get("DOCKER_HEALTHCHECK"):
        return True

    if os.path.exists("/.dockerenv"):
        return True

    if not sys.stdout.isatty():
        return True

    return False


class ServerTqdm(tqdm):
    """Custom tqdm class that works in Docker containers without TTY"""

    def __init__(self, *args, **kwargs):
        self.is_server = is_docker_environment()
        super().__init__(*args, **kwargs)

    def update(self, n=1):
        result = super().update(n)

        if result and self.is_server:
            print(f"{self}")

        return result

    def display(self, msg=None, pos=None):
        if not self.is_server:
            return super().display(msg, pos)
        return None


class ServerAsyncTqdm(atqdm):
    """Custom async tqdm class that works in Docker containers without TTY"""

    def __init__(self, *args, **kwargs):
        self.is_server = is_docker_environment()
        super().__init__(*args, **kwargs)

    def update(self, n=1):
        result = super().update(n)

        if result and self.is_server:
            print(f"{self}")

        return result

    def display(self, msg=None, pos=None):
        if not self.is_server:
            return super().display(msg, pos)
        return None


# -----------------------------
# Logging Configuration
# -----------------------------
def setup_logging():
    handler = colorlog.StreamHandler()
    handler.setFormatter(
        colorlog.ColoredFormatter(
            "%(log_color)s%(levelname)-8s%(reset)s %(blue)s%(name)s%(reset)s: %(message)s",
            datefmt=None,
            reset=True,
            log_colors={
                "DEBUG": "cyan",
                "INFO": "green",
                "WARNING": "yellow",
                "ERROR": "red",
                "CRITICAL": "red,bg_white",
            },
            secondary_log_colors={},
            style="%",
        )
    )

    logger = colorlog.getLogger("couchbase_importer")
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    return logger


logger = setup_logging()

# -----------------------------
# Config Couchbase
# -----------------------------
COUCHBASE_HOST = "couchbase"
USERNAME = "admin"
PASSWORD = "admin1234"
PORT = 8091

BATCH_SIZE = 1000
MAX_CONCURRENT_BATCHES = 10
CHUNK_SIZE = 10000

buckets_config = [
    {"name": "programs", "ram_quota_mb": 128},
    {"name": "users", "ram_quota_mb": 256},
    {"name": "viewing_logs", "ram_quota_mb": 7168},
    {"name": "channels", "ram_quota_mb": 128},
]


# -----------------------------
# Progress tracking utilities
# -----------------------------
def create_progress_bar(total, description):
    """Create a tqdm progress bar for async operations"""
    return ServerAsyncTqdm(
        total=total,
        desc=description,
        unit="docs",
        unit_scale=True,
        colour="green",
        dynamic_ncols=True,
        leave=True,
    )


def create_sync_progress_bar(total, description):
    """Create a tqdm progress bar for synchronous operations"""
    return ServerTqdm(
        total=total,
        desc=description,
        unit="docs",
        unit_scale=True,
        colour="blue",
        dynamic_ncols=True,
        leave=True,
    )


# -----------------------------
# Helper functions
# -----------------------------
def count_csv_rows(file_path):
    """Count total rows in CSV file"""
    with open(file_path, encoding="utf-8") as f:
        return sum(1 for _ in f) - 1  # Subtract header


def wait_for_couchbase():
    url = f"http://{COUCHBASE_HOST}:{PORT}/pools/default"
    logger.info("🔄 Waiting for Couchbase to be ready...")
    while True:
        try:
            r = requests.get(url, auth=(USERNAME, PASSWORD), timeout=5)
            if r.status_code == 200:
                logger.info("✅ Couchbase is ready!")
                return
        except Exception:
            pass
        time.sleep(2)


async def create_buckets(cluster):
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
            logger.info(f"✅ Bucket '{b['name']}' created!")
        except BucketAlreadyExistsException:
            logger.warning(f"⚠️ Bucket '{b['name']}' already exists.")
        except Exception as e:
            logger.error(f"❌ Error creating bucket '{b['name']}': {e}")
    logger.info("⏳ Waiting for buckets to be ready...")
    await asyncio.sleep(3)


def all_buckets_exist(cluster):
    """Check if all required buckets exist"""
    mgr = cluster.buckets()
    try:
        existing = {b.name for b in mgr.get_all_buckets()}
        required = {b["name"] for b in buckets_config}
        return required.issubset(existing)
    except Exception as e:
        logger.error(f"❌ Error checking buckets: {e}")
        return False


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
        if chunk:
            yield chunk


async def bulk_upsert_batch(collection, documents, progress_bar):
    """Async bulk upsert for a batch of documents"""
    tasks = []
    for key, doc in documents:
        tasks.append(collection.upsert(key, doc))

    try:
        await asyncio.gather(*tasks, return_exceptions=True)
        progress_bar.update(len(documents))
    except Exception as e:
        logger.error(f"❌ Error in bulk upsert batch: {e}")
        error_count = 0
        for key, doc in documents:
            try:
                await collection.upsert(key, doc)
            except Exception as individual_error:
                error_count += 1
                if error_count <= 5:
                    logger.error(
                        f"❌ Error upserting document {key}: {individual_error}"
                    )
        progress_bar.update(len(documents))


async def process_csv_chunk_async(collection, chunk, doc_processor, progress_bar):
    """Process a chunk of CSV data asynchronously"""
    documents = []
    error_count = 0

    for row in chunk:
        try:
            key, doc = doc_processor(row)
            documents.append((key, doc))

            if len(documents) >= BATCH_SIZE:
                await bulk_upsert_batch(collection, documents, progress_bar)
                documents = []
        except Exception as e:
            error_count += 1
            if error_count <= 10:
                logger.error(f"❌ Error processing row: {e}")

    # Process remaining documents
    if documents:
        await bulk_upsert_batch(collection, documents, progress_bar)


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
        logger.info(f"📊 Loaded preferences for {len(self.preferences):,} users")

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
                logger.warning(f"⚠️ Error getting program {pid}: {e}")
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
                logger.warning(f"⚠️ Error getting channel {channel_id}: {e}")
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
                logger.warning(f"⚠️ Error getting user {user_id}: {e}")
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

    # Count total rows first
    total_rows = count_csv_rows(file_path)
    logger.info(f"📦 Starting import of {total_rows:,} programs...")

    # Create progress bar
    progress_bar = create_progress_bar(total_rows, "Programs")

    # Process in chunks
    semaphore = asyncio.Semaphore(MAX_CONCURRENT_BATCHES)
    tasks = []

    for chunk in read_csv_in_chunks(file_path):

        async def process_chunk(chunk=chunk):
            async with semaphore:
                await process_csv_chunk_async(
                    collection, chunk, process_program_row, progress_bar
                )

        tasks.append(process_chunk())

    await asyncio.gather(*tasks)
    progress_bar.close()
    logger.info(f"✅ Programs import completed: {total_rows:,} records")


async def import_channels_async(file_path, async_cluster):
    """Import channels using async operations"""
    collection = async_cluster.bucket("channels").default_collection()

    total_rows = count_csv_rows(file_path)
    logger.info(f"📺 Starting import of {total_rows:,} channels...")

    progress_bar = create_progress_bar(total_rows, "Channels")

    semaphore = asyncio.Semaphore(MAX_CONCURRENT_BATCHES)
    tasks = []

    for chunk in read_csv_in_chunks(file_path):

        async def process_chunk(chunk=chunk):
            async with semaphore:
                await process_csv_chunk_async(
                    collection, chunk, process_channel_row, progress_bar
                )

        tasks.append(process_chunk())

    await asyncio.gather(*tasks)
    progress_bar.close()
    logger.info(f"✅ Channels import completed: {total_rows:,} records")


async def import_users_async(user_file, pref_file, async_cluster):
    """Import users using async operations"""
    collection = async_cluster.bucket("users").default_collection()

    user_processor = UserProcessor(pref_file)

    total_rows = count_csv_rows(user_file)
    logger.info(f"👥 Starting import of {total_rows:,} users...")

    progress_bar = create_progress_bar(total_rows, "Users")

    semaphore = asyncio.Semaphore(MAX_CONCURRENT_BATCHES)
    tasks = []

    for chunk in read_csv_in_chunks(user_file):

        async def process_chunk(chunk=chunk):
            async with semaphore:
                await process_csv_chunk_async(
                    collection, chunk, user_processor.process_user_row, progress_bar
                )

        tasks.append(process_chunk())

    await asyncio.gather(*tasks)
    progress_bar.close()
    logger.info(f"✅ Users import completed: {total_rows:,} records")


async def import_viewing_logs_async(file_path, async_cluster, sync_cluster):
    """Import viewing logs using async operations"""
    collection = async_cluster.bucket("viewing_logs").default_collection()

    viewing_processor = ViewingLogProcessor(sync_cluster)

    total_rows = count_csv_rows(file_path)
    logger.info(f"📊 Starting import of {total_rows:,} viewing logs...")

    progress_bar = create_progress_bar(total_rows, "Viewing Logs")

    semaphore = asyncio.Semaphore(MAX_CONCURRENT_BATCHES)
    tasks = []

    for chunk in read_csv_in_chunks(file_path):

        async def process_chunk(chunk=chunk):
            async with semaphore:
                await process_csv_chunk_async(
                    collection,
                    chunk,
                    viewing_processor.process_viewing_log_row,
                    progress_bar,
                )

        tasks.append(process_chunk())

    await asyncio.gather(*tasks)
    progress_bar.close()
    logger.info(f"✅ Viewing logs import completed: {total_rows:,} records")


# -----------------------------
# Main async function
# -----------------------------
async def main():
    logger.info(
        "🚀 Starting optimized Couchbase import with enhanced progress tracking"
    )
    start_time = time.time()

    wait_for_couchbase()

    # Create synchronous cluster for bucket management and lookups
    sync_cluster = Cluster(
        f"couchbase://{COUCHBASE_HOST}",
        authenticator=PasswordAuthenticator(USERNAME, PASSWORD),
    )

    logger.info("🗃️ Creating buckets...")
    await create_buckets(sync_cluster)

    if all_buckets_exist(sync_cluster):
        logger.info("🛑 All buckets already exist. Skipping data import.")
        logger.info("ℹ️ If you want to re-import data, please flush the buckets first.")
        logger.info("🎉 Setup completed successfully!")
        return

    async_cluster = AsyncCluster(
        f"couchbase://{COUCHBASE_HOST}",
        authenticator=PasswordAuthenticator(USERNAME, PASSWORD),
    )

    await import_programs_async("auditel/epg_programs.csv", async_cluster)
    await import_channels_async("auditel/epg_channels.csv", async_cluster)
    await import_users_async(
        "auditel/user_demographic_features.csv",
        "auditel/user_preferences.csv",
        async_cluster,
    )
    await import_viewing_logs_async(
        "auditel/log2_3min_groups_clean_timeslot_wdwe.csv", async_cluster, sync_cluster
    )

    total_time = time.time() - start_time
    if total_time < 60:
        time_str = f"{total_time:.2f} seconds"
    else:
        time_str = f"{total_time / 60:.2f} minutes"
    logger.info(f"🎉 Import completed successfully in {time_str}!")


# -----------------------------
# Entry point
# -----------------------------
if __name__ == "__main__":
    asyncio.run(main())
