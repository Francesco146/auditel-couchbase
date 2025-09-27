import asyncio
import csv
import logging
import os
import sys
import time
from collections import defaultdict
from datetime import datetime
from typing import Any, Dict, List, Tuple

import colorlog
import requests
from acouchbase.cluster import Cluster as AsyncCluster
from couchbase.auth import PasswordAuthenticator
from couchbase.cluster import Cluster
from couchbase.exceptions import AmbiguousTimeoutException, BucketAlreadyExistsException
from couchbase.management.buckets import BucketType, CreateBucketSettings
from tqdm import tqdm
from tqdm.asyncio import tqdm as atqdm

# TODO:
# 1. Aggiungere campo denormalizzato total_users in ViewingLogGroupProcessor (calcolata come somma delle lunghezze delle liste users nei gruppi)
# 2. Aggiungere campo family_id, epg_channel_id in ViewingLogGroupProcessor (dalla row del log)
# 3. Refactor di sto script in più moduli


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
    # {"name": "viewing_logs", "ram_quota_mb": 7168},
    {
        "name": "viewing_logs_grouped",
        "ram_quota_mb": 7168,
    },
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


def required_buckets_are_empty(cluster, buckets_config):
    for b in buckets_config:
        bucket_name = b["name"]
        stmt = f"SELECT META().id FROM `{bucket_name}` LIMIT 1;"
        rows = cluster.query(stmt)
        for _ in rows:
            return False
    return True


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


async def universal_batch_upsert(
    collection, documents, progress_bar, operation_name="batch upsert"
):
    if not documents:
        logger.warning(f"⚠️ No documents provided for {operation_name}")
        return

    tasks = []
    for key, doc in documents:
        if not key or not doc:
            logger.warning(f"⚠️ Invalid document: key='{key}', doc='{doc}'")
            continue
        tasks.append(collection.upsert(key, doc))

    if not tasks:
        logger.warning(f"⚠️ No valid documents to process for {operation_name}")
        return

    try:
        results = await asyncio.gather(*tasks, return_exceptions=True)
        success_count = sum(
            1 for result in results if not isinstance(result, Exception)
        )

        if success_count == len(tasks):
            progress_bar.update(len(documents))
            logger.debug(
                f"✅ {operation_name}: Successfully processed {len(documents)} documents"
            )
        else:
            # Log details about failed operations
            failed_count = len(tasks) - success_count
            logger.warning(
                f"⚠️ {operation_name}: {failed_count} out of {len(tasks)} operations failed"
            )

            error_count = 0
            for i, result in enumerate(results):
                if isinstance(result, AmbiguousTimeoutException) and error_count < 5:
                    error_count += 1
                    continue

                if isinstance(result, Exception) and error_count < 5:
                    key, _ = documents[i]
                    logger.error(
                        f"❌ {operation_name} failed for key '{key}': {result}"
                    )
                    error_count += 1
                elif isinstance(result, Exception) and error_count == 5:
                    logger.error(
                        f"❌ {operation_name}: Suppressing additional error messages..."
                    )
                    break

            progress_bar.update(success_count)
    except Exception as e:
        logger.error(f"❌ Error in {operation_name}: {e}")
        await _handle_individual_upserts(
            collection, documents, progress_bar, operation_name
        )


async def _handle_individual_upserts(
    collection, documents, progress_bar, operation_name
):
    """Handle individual upserts when batch fails"""
    success_count = 0
    error_count = 0

    for key, doc in documents:
        try:
            await collection.upsert(key, doc)
            success_count += 1
        except Exception as individual_error:
            error_count += 1
            if error_count <= 10:  # Limit error logging to prevent spam
                logger.error(
                    f"❌ {operation_name} failed for document key '{key}': {type(individual_error).__name__}: {individual_error}"
                )
                # Log document size for debugging
                doc_size = len(str(doc)) if doc else 0
                logger.debug(f"   Document size: {doc_size} characters, Key: {key}")
            elif error_count == 11:
                logger.error(
                    f"❌ Too many {operation_name} errors, suppressing further error messages..."
                )

    progress_bar.update(success_count)
    if error_count > 0:
        logger.warning(f"⚠️ {operation_name}: {error_count} individual documents failed")


async def process_csv_chunk_async(collection, chunk, doc_processor, progress_bar):
    """Process a chunk of CSV data asynchronously"""
    documents = []
    error_count = 0

    for row in chunk:
        try:
            key, doc = doc_processor(row)
            documents.append((key, doc))

            if len(documents) >= BATCH_SIZE:
                await universal_batch_upsert(
                    collection, documents, progress_bar, "CSV chunk processing"
                )
                documents = []
        except Exception as e:
            error_count += 1
            if error_count <= 10:
                logger.error(f"❌ Error processing row: {e}")

    # Process remaining documents
    if documents:
        await universal_batch_upsert(
            collection, documents, progress_bar, "CSV chunk processing (remaining)"
        )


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
            "is_subscriber": row["is_subscriber"].lower() == "t",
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


class ViewingLogGroupProcessor:
    """Process viewing logs into grouped format"""

    def __init__(self):
        # Dictionary to hold grouped data: {(starttime, endtime, program_id): data}
        self.grouped_logs: Dict[Tuple[str, str, int], Dict[str, Any]] = {}
        self._processed_count = 0
        self._error_count = 0

    def _get_or_create_group_data(
        self, group_key: Tuple[str, str, int]
    ) -> Dict[str, Any]:
        """Get or create group data for a given key"""
        if group_key not in self.grouped_logs:
            self.grouped_logs[group_key] = {
                "starttime": None,
                "endtime": None,
                "program_id": None,
                "time_slot": None,
                "day_of_week": None,
                "groups_dict": defaultdict(list),  # {group_id: [user_entries]}
            }
        return self.grouped_logs[group_key]

    def add_viewing_log(self, row: Dict[str, Any]) -> None:
        """Add a viewing log row to the grouped structure"""
        try:
            # Validate required fields exist
            required_fields = [
                "program_id",
                "user",
                "group_id",
                "id",
                "starttime",
                "endtime",
                "time_slot",
                "day_of_week",
            ]
            missing_fields = [
                field
                for field in required_fields
                if field not in row or row[field] is None
            ]
            if missing_fields:
                logger.warning(f"⚠️ Missing required fields in row: {missing_fields}")
                self._error_count += 1
                return

            pid = int(row["program_id"])
            user_id = int(row["user"])
            group_id = int(row["group_id"])
            log_id = int(row["id"])
            starttime = str(row["starttime"]).strip()
            endtime = str(row["endtime"]).strip()
            time_slot = str(row["time_slot"]).strip()
            day_of_week = str(row["day_of_week"]).strip()

            # Validate datetime format
            try:
                datetime.fromisoformat(starttime)
                datetime.fromisoformat(endtime)
            except ValueError as dt_error:
                logger.warning(f"⚠️ Invalid datetime format in row {log_id}: {dt_error}")
                self._error_count += 1
                return

        except (ValueError, KeyError) as e:
            logger.warning(f"⚠️ Invalid values in row: {e}")
            self._error_count += 1
            return

        # Create the grouping key
        group_key = (starttime, endtime, pid)

        # Get or create the group data
        group_data = self._get_or_create_group_data(group_key)

        # Initialize group data if not already set
        if group_data["starttime"] is None:
            group_data["starttime"] = starttime
            group_data["endtime"] = endtime
            group_data["program_id"] = pid
            group_data["time_slot"] = time_slot
            group_data["day_of_week"] = day_of_week

        # Add user to the appropriate group
        user_entry = {"log_id": log_id, "user_id": user_id}
        group_data["groups_dict"][group_id].append(user_entry)
        self._processed_count += 1

    def _validate_group_data(
        self, group_key: Tuple[str, str, int], group_data: Dict[str, Any]
    ) -> bool:
        """Validate group data integrity"""
        required_keys = [
            "starttime",
            "endtime",
            "program_id",
            "time_slot",
            "day_of_week",
            "groups_dict",
        ]
        if not all(key in group_data for key in required_keys):
            logger.warning(f"⚠️ Incomplete group data for key {group_key}")
            return False

        if not group_data["groups_dict"]:
            logger.warning(f"⚠️ Empty groups_dict for key {group_key}")
            return False

        return True

    def _convert_groups_dict(
        self,
        group_key: Tuple[str, str, int],
        groups_dict: Dict[int, List[Dict[str, Any]]],
    ) -> List[Dict[str, Any]]:
        """Convert groups_dict to final format"""
        groups = []
        for group_id, users in groups_dict.items():
            if not users:
                logger.warning(
                    f"⚠️ Empty user list for group {group_id} in key {group_key}"
                )
                continue
            groups.append({"group_id": group_id, "users": users})
        return groups

    def _create_document_key(
        self, starttime: str, program_id: int, endtime: str
    ) -> str:
        """Create document key with date validation"""
        try:
            date_part = datetime.fromisoformat(starttime).strftime("%Y-%m-%d")
            return f"vlog_grouped::{date_part}::{program_id}::{starttime}::{endtime}"
        except ValueError as date_error:
            raise ValueError(f"Invalid date format for document creation: {date_error}")

    def get_grouped_documents(self) -> List[Tuple[str, Dict[str, Any]]]:
        """Convert grouped data to final document format"""
        documents = []
        conversion_errors = 0

        logger.info(
            f"📊 Converting {len(self.grouped_logs)} grouped logs to documents..."
        )
        if self._error_count > 0:
            logger.warning(f"⚠️ {self._error_count} rows had errors during processing")

        for group_key, group_data in self.grouped_logs.items():
            try:
                starttime, endtime, program_id = group_key

                # Validate group data integrity using helper method
                if not self._validate_group_data(group_key, group_data):
                    conversion_errors += 1
                    continue

                # Convert groups_dict using helper method
                groups = self._convert_groups_dict(group_key, group_data["groups_dict"])
                if not groups:
                    logger.warning(f"⚠️ No valid groups found for key {group_key}")
                    conversion_errors += 1
                    continue

                # Create the final document
                doc = {
                    "type": "viewing_log_grouped",
                    "starttime": group_data["starttime"],
                    "endtime": group_data["endtime"],
                    "program_id": group_data["program_id"],
                    "time_slot": group_data["time_slot"],
                    "day_of_week": group_data["day_of_week"],
                    "groups": groups,
                }

                # Create key using helper method
                try:
                    key = self._create_document_key(starttime, program_id, endtime)
                    documents.append((key, doc))
                except ValueError as date_error:
                    logger.warning(f"⚠️ {date_error}")
                    conversion_errors += 1
                    continue

            except Exception as e:
                logger.error(f"❌ Error processing group key {group_key}: {e}")
                conversion_errors += 1
                continue

        if conversion_errors > 0:
            logger.warning(
                f"⚠️ {conversion_errors} groups had errors during document conversion"
            )

        logger.info(f"📦 Successfully converted {len(documents)} grouped documents")
        return documents

    def get_stats(self) -> Dict[str, int]:
        """Get processing statistics"""
        return {
            "processed_rows": self._processed_count,
            "error_rows": self._error_count,
            "grouped_logs": len(self.grouped_logs),
            "total_groups": sum(
                len(group_data["groups_dict"])
                for group_data in self.grouped_logs.values()
            ),
        }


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


async def import_viewing_logs_grouped_async(file_path, async_cluster):
    """Import viewing logs in grouped format"""
    collection = async_cluster.bucket("viewing_logs_grouped").default_collection()

    # Validate collection connection
    logger.info("🔗 Validating collection connection...")
    try:
        # Try a simple operation to verify connection
        test_key = f"connection_test_{int(time.time())}"
        await collection.upsert(test_key, {"test": True})
        await collection.remove(test_key)
        logger.info("✅ Collection connection validated")
    except Exception as conn_error:
        logger.error(f"❌ Collection connection failed: {conn_error}")
        raise

    total_rows = count_csv_rows(file_path)
    logger.info(
        f"📊 Starting import of grouped viewing logs from {total_rows:,} records..."
    )

    progress_bar = create_progress_bar(total_rows, "Grouped Viewing Logs")

    # Process all data to create grouped structure
    group_processor = ViewingLogGroupProcessor()

    for chunk in read_csv_in_chunks(file_path):
        for row in chunk:
            group_processor.add_viewing_log(row)
            progress_bar.update(1)

    progress_bar.close()

    # Log processing statistics
    stats = group_processor.get_stats()
    logger.info("📈 Processing Statistics:")
    logger.info(f"   - Total rows processed: {stats['processed_rows']:,}")
    logger.info(f"   - Rows with errors: {stats['error_rows']:,}")
    logger.info(f"   - Grouped logs created: {stats['grouped_logs']:,}")
    logger.info(f"   - Total groups: {stats['total_groups']:,}")

    # Get grouped documents and save them
    grouped_docs = group_processor.get_grouped_documents()
    logger.info(
        f"📦 Created {len(grouped_docs):,} grouped documents from {stats['processed_rows']:,} individual logs"
    )

    # Validate documents before saving
    logger.info("🔍 Validating grouped documents before saving...")
    invalid_docs = 0
    sample_logged = False
    for i, (key, doc) in enumerate(grouped_docs):
        if not key or not doc:
            invalid_docs += 1
            logger.warning(
                f"⚠️ Invalid document at index {i}: key='{key}', doc exists={doc is not None}"
            )
        elif not sample_logged and i < 3:  # Log first 3 document samples
            logger.debug(
                f"📋 Sample document {i}: key='{key}', doc keys={list(doc.keys()) if doc else None}"
            )
            if doc and "groups" in doc:
                logger.debug(f"   Groups count: {len(doc['groups'])}")
            sample_logged = i == 2

    if invalid_docs > 0:
        logger.warning(
            f"⚠️ Found {invalid_docs} invalid documents out of {len(grouped_docs)}"
        )
    else:
        logger.info("✅ All documents passed validation")

    # Save grouped documents in batches
    progress_bar_save = create_progress_bar(
        len(grouped_docs), "Saving Grouped Documents"
    )

    semaphore = asyncio.Semaphore(MAX_CONCURRENT_BATCHES)
    save_tasks = []

    # Split grouped docs into batches
    for i in range(0, len(grouped_docs), BATCH_SIZE):
        batch = grouped_docs[i : i + BATCH_SIZE]

        async def save_batch(batch=batch):
            async with semaphore:
                await universal_batch_upsert(
                    collection, batch, progress_bar_save, "Grouped documents saving"
                )

        save_tasks.append(save_batch())

    await asyncio.gather(*save_tasks)
    progress_bar_save.close()

    logger.info(
        f"✅ Grouped viewing logs import completed: {len(grouped_docs):,} grouped documents"
    )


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

    if all_buckets_exist(sync_cluster) and not required_buckets_are_empty(
        sync_cluster, buckets_config
    ):
        logger.info(
            "🛑 All buckets already exist and are not empty. Skipping data import."
        )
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
    await import_viewing_logs_grouped_async(
        "auditel/log2_3min_groups_clean_timeslot_wdwe.csv", async_cluster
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
