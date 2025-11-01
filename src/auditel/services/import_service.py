"""Import service for coordinating data import operations."""

import asyncio
import logging
from typing import Any, Dict, List

from acouchbase.collection import Collection as AsyncCollection

from ..config.settings import AppConfig
from ..data.processors import (
    UserProcessor,
    ViewingLogProcessor,
)
from ..data.readers import CSVReader
from ..database.connection import CouchbaseConnection
from ..database.index_manager import IndexManager
from ..database.manager import BucketManager
from ..database.operations import DocumentOperations
from ..utils.progress import ServerAsyncTqdm, create_progress_bar


class ImportService:
    """Service for coordinating data import operations."""

    def __init__(self, config: AppConfig, connection: CouchbaseConnection):
        """
        Initialize import service.

        Args:
            config: Application configuration
            connection: Database connection manager
        """
        self.config = config
        self.connection = connection
        self.bucket_manager = BucketManager(connection)
        self.index_manager = IndexManager(connection)
        self.doc_ops = DocumentOperations()
        self.csv_reader = CSVReader(config.import_settings)
        self.logger = logging.getLogger(__name__)

    async def setup_buckets(self) -> bool:
        """
        Set up all required buckets.

        Returns:
            True if setup successful, False if buckets already exist and are non-empty
        """
        self.logger.info("🗃️ Setting up buckets...")

        # Check if buckets already exist
        required_names = {bucket.name for bucket in self.config.buckets}
        buckets_exist = self.bucket_manager.all_buckets_exist(required_names)
        buckets_non_empty = self.bucket_manager.all_buckets_non_empty(required_names)

        if buckets_exist and buckets_non_empty:
            self.logger.info("🛑 All buckets already exist and are non-empty.")
            self.logger.info(
                "ℹ️ If you want to re-import data, please flush the buckets first."
            )
            return False

        # Create buckets
        await self.bucket_manager.create_buckets(self.config.buckets)
        return True

    async def import_all_data(self) -> None:
        """Import all CSV data into Couchbase buckets."""
        settings = self.config.import_settings

        # Import in dependency order
        await self.import_users(settings.users_file, settings.preferences_file)
        await self.import_viewing_logs(settings.viewing_logs_file)

    async def import_users(self, users_file: str, preferences_file: str) -> None:
        """
        Import users from CSV files.

        Args:
            users_file: Path to users CSV file
            preferences_file: Path to preferences CSV file
        """
        collection = self.connection.async_cluster.bucket("users").default_collection()
        processor = UserProcessor(preferences_file)

        total_rows = self.csv_reader.count_rows(users_file)
        self.logger.info(f"👥 Starting import of {total_rows:,} users...")

        progress_bar = create_progress_bar(total_rows, "Users")
        await self._process_csv_file(
            collection, users_file, processor.process_row, progress_bar
        )

        self.logger.info(f"✅ Users import completed: {total_rows:,} records")

    async def import_viewing_logs(self, file_path: str) -> None:
        """
        Import viewing logs from CSV file.

        Args:
            file_path: Path to viewing logs CSV file
        """
        settings = self.config.import_settings
        collection = self.connection.async_cluster.bucket(
            "viewing_logs"
        ).default_collection()
        processor = ViewingLogProcessor(
            self.connection,
            settings.programs_file,
            settings.channels_file,
        )

        total_rows = self.csv_reader.count_rows(file_path)
        self.logger.info(f"📊 Starting import of {total_rows:,} viewing logs...")

        progress_bar = create_progress_bar(total_rows, "Viewing Logs")
        await self._process_csv_file(
            collection, file_path, processor.process_row, progress_bar
        )

        self.logger.info(f"✅ Viewing logs import completed: {total_rows:,} records")

    def create_deferred_indexes(self) -> None:
        """Create index definitions with deferred building (fast, no data scanning)."""
        self.index_manager.create_indexes(defer_build=True)

    def build_indexes(self) -> None:
        """Build all deferred indexes in one pass (much faster than building during creation)."""
        self.index_manager.build_deferred_indexes()

    def verify_indexes(self) -> None:
        """Verify all indexes exist and are built (for when data already exists)."""
        # First ensure indexes are created
        self.index_manager.create_indexes(defer_build=True)
        # Then build any that need building
        self.index_manager.build_deferred_indexes()

    async def _process_csv_file(
        self,
        collection: AsyncCollection,
        file_path: str,
        processor_func,
        progress_bar: ServerAsyncTqdm,
    ) -> None:
        """
        Process CSV file with concurrent batch operations.

        Args:
            collection: Async collection to insert into
            file_path: Path to CSV file
            processor_func: Function to process each row
            progress_bar: Progress bar to update
        """
        semaphore = asyncio.Semaphore(
            self.config.import_settings.max_concurrent_batches
        )
        tasks = []

        for chunk in self.csv_reader.read_chunks(file_path):

            async def process_chunk(chunk=chunk):
                async with semaphore:
                    await self._process_chunk(
                        collection, chunk, processor_func, progress_bar
                    )

            tasks.append(process_chunk())

        await asyncio.gather(*tasks)
        progress_bar.close()

    async def _process_chunk(
        self,
        collection: AsyncCollection,
        chunk: List[Dict[str, Any]],
        processor_func,
        progress_bar: ServerAsyncTqdm,
    ) -> None:
        """
        Process a chunk of CSV data.

        Args:
            collection: Async collection to insert into
            chunk: Chunk of CSV rows
            processor_func: Function to process each row
            progress_bar: Progress bar to update
        """
        documents = []
        error_count = 0

        for row in chunk:
            try:
                key, doc = processor_func(row)
                documents.append((key, doc))

                if len(documents) >= self.config.import_settings.batch_size:
                    await self.doc_ops.bulk_upsert_batch(
                        collection, documents, progress_bar
                    )
                    documents = []

            except Exception as e:
                error_count += 1
                if error_count <= 10:
                    self.logger.error(f"❌ Error processing row: {e}")

        # Process remaining documents
        if documents:
            await self.doc_ops.bulk_upsert_batch(collection, documents, progress_bar)
