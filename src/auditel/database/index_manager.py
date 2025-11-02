"""Index management operations for Couchbase."""

import logging
import time
from typing import Dict, List

from couchbase.exceptions import (
    AmbiguousTimeoutException,
    InternalServerFailureException,
    QueryIndexAlreadyExistsException,
)

from ..utils.progress import create_progress_bar
from .connection import CouchbaseConnection


class IndexConfig:
    """Configuration for a single index."""

    def __init__(
        self, name: str, bucket: str, statement: str, defer_build: bool = False
    ):
        """
        Initialize index configuration.

        Args:
            name: Index name
            bucket: Bucket name the index belongs to
            statement: CREATE INDEX N1QL statement
            defer_build: Whether to defer index building
        """
        self.name = name
        self.bucket = bucket
        self.statement = statement
        self.defer_build = defer_build


class IndexManager:
    """Manages Couchbase index operations."""

    def __init__(self, connection: CouchbaseConnection):
        """
        Initialize index manager.

        Args:
            connection: Couchbase connection manager
        """
        self.connection = connection
        self.logger = logging.getLogger(__name__)

        # Define required indexes with deferred building for performance
        self.required_indexes = [
            IndexConfig(
                name="idx_viewing_logs_pid_group",
                bucket="viewing_logs",
                statement="CREATE INDEX idx_viewing_logs_pid_group ON viewing_logs(program.pid, group_id, id) WITH {'defer_build': true}",
                defer_build=True,
            ),
            IndexConfig(
                name="idx_endtime_starttime_channel",
                bucket="viewing_logs",
                statement="CREATE INDEX idx_endtime_starttime_channel ON viewing_logs(endtime, starttime, channel) WITH {'defer_build': true}",
                defer_build=True,
            ),
            IndexConfig(
                name="idx_user_id",
                bucket="users",
                statement="CREATE INDEX idx_user_id ON users(user_id) WITH {'defer_build': true}",
                defer_build=True,
            ),
            IndexConfig(
                name="idx_program_genre_endtime_starttime_user_id",
                bucket="viewing_logs",
                statement="CREATE INDEX idx_program_genre_endtime_starttime_user_id ON viewing_logs((program.genre), endtime, starttime, user_id) WITH {'defer_build': true}",
                defer_build=True,
            ),
        ]

    def get_existing_indexes(self) -> Dict[str, List[str]]:
        """
        Get existing indexes grouped by bucket.

        Returns:
            Dictionary mapping bucket names to lists of index names
        """
        try:
            query = """
            SELECT idx.name as index_name, idx.keyspace_id as bucket_name
            FROM system:indexes idx
            WHERE idx.keyspace_id IN ['users', 'viewing_logs']
            """
            result = self.connection.sync_cluster.query(query)

            indexes_by_bucket = {}
            for row in result:
                bucket = row["bucket_name"]
                index_name = row["index_name"]
                if bucket not in indexes_by_bucket:
                    indexes_by_bucket[bucket] = []
                indexes_by_bucket[bucket].append(index_name)

            return indexes_by_bucket
        except Exception as e:
            self.logger.error(f"❌ Error checking existing indexes: {e}")
            return {}

    def check_index_exists_and_built(self, index_name: str, bucket_name: str) -> bool:
        """
        Check if an index exists and is built.

        Args:
            index_name: Name of the index
            bucket_name: Name of the bucket

        Returns:
            True if index exists and is built, False otherwise
        """
        try:
            query = f"""
            SELECT idx.state
            FROM system:indexes idx
            WHERE idx.name = '{index_name}' AND idx.keyspace_id = '{bucket_name}'
            """
            result = self.connection.sync_cluster.query(query)
            rows = list(result)

            if not rows:
                return False

            state = rows[0]["state"]
            return state == "online"
        except Exception as e:
            self.logger.warning(f"⚠️ Error checking index {index_name}: {e}")
            return False

    def create_indexes(self, defer_build: bool = True) -> None:
        """Create all required indexes.

        Args:
            defer_build: If True, creates indexes with deferred building (faster for bulk imports).
                        Caller must call build_deferred_indexes() after data import.
        """
        self.logger.info("🔍 Creating database indexes...")

        indexes_to_create = self._filter_indexes_to_create()
        if not indexes_to_create:
            self.logger.info("🎉 All indexes already exist and are built!")
            return

        progress_bar = create_progress_bar(
            total=len(indexes_to_create), description="Creating Indexes", unit="idx"
        )

        created_indexes = []
        for index_config in indexes_to_create:
            if self._create_single_index(index_config, progress_bar):
                created_indexes.append(index_config.name)

        progress_bar.close()

        # Only wait for immediate builds (non-deferred indexes)
        if not defer_build and created_indexes:
            self._wait_for_indexes_to_build(created_indexes)
        elif defer_build:
            self.logger.info(
                "📋 Indexes created with deferred building"
            )

    def _filter_indexes_to_create(self) -> List[IndexConfig]:
        """Filter indexes that need to be created."""
        indexes_to_create = []
        for index_config in self.required_indexes:
            if not self.check_index_exists_and_built(
                index_config.name, index_config.bucket
            ):
                indexes_to_create.append(index_config)
                self.logger.info(f"📝 Index '{index_config.name}' needs to be created")
            else:
                self.logger.info(
                    f"✅ Index '{index_config.name}' already exists and is built"
                )
        return indexes_to_create

    def _create_single_index(self, index_config: IndexConfig, progress_bar) -> bool:
        """Create a single index with error handling.

        Returns:
            True if index was created or is being built, False otherwise
        """
        try:
            self.logger.info(f"🔨 Creating index: {index_config.name}")
            self.connection.sync_cluster.query(index_config.statement).execute()
            progress_bar.update(1)
            return True
        except InternalServerFailureException as e:
            if "Build Already In Progress" in str(e):
                self.logger.info(
                    f"⏳ Index '{index_config.name}' is already being built in background"
                )
                progress_bar.update(1)
                return True
            else:
                self.logger.error(f"❌ Error creating index '{index_config.name}': {e}")
                progress_bar.update(1)
                return False
        except QueryIndexAlreadyExistsException:
            self.logger.info(f"ℹ️ Index '{index_config.name}' already exists")
            progress_bar.update(1)
            return False
        except AmbiguousTimeoutException:
            self.logger.warning(
                f"⚠️ Timeout while creating index '{index_config.name}'. It may still be being created."
            )
            progress_bar.update(1)
            return False
        except Exception as e:
            self.logger.error(f"❌ Error creating index '{index_config.name}': {e}")
            progress_bar.update(1)
            return False

    def _wait_for_indexes_to_build(self, index_names: List[str]) -> None:
        """
        Wait for indexes to be built.

        Args:
            index_names: List of index names to wait for
        """
        self.logger.info("⏳ Waiting for indexes to be built...")

        progress_bar = create_progress_bar(
            total=len(index_names), description="Building Indexes", unit="idx"
        )

        built_indexes = set()
        max_wait_time = 60 * 35  # 35 minutes max wait
        start_time = time.time()

        while (
            len(built_indexes) < len(index_names)
            and (time.time() - start_time) < max_wait_time
        ):
            self._check_and_update_built_indexes(
                index_names, built_indexes, progress_bar
            )

            if len(built_indexes) < len(index_names):
                time.sleep(2)  # Wait 2 seconds before checking again

        progress_bar.close()
        self._log_final_index_status(index_names, built_indexes)

    def _check_and_update_built_indexes(
        self, index_names: List[str], built_indexes: set, progress_bar
    ) -> None:
        """Check and update built indexes status."""
        for index_name in index_names:
            if index_name not in built_indexes:
                bucket_name = self._get_bucket_for_index(index_name)

                if bucket_name and self.check_index_exists_and_built(
                    index_name, bucket_name
                ):
                    built_indexes.add(index_name)
                    progress_bar.update(1)
                    self.logger.info(f"✅ Index '{index_name}' is now built")

    def _get_bucket_for_index(self, index_name: str) -> str:
        """Get bucket name for a given index."""
        for config in self.required_indexes:
            if config.name == index_name:
                return config.bucket
        return ""

    def are_all_indexes_built(self) -> bool:
        """Check if all required indexes are built and online.

        Returns:
            True if all required indexes exist and are online, False otherwise
        """
        try:
            for index_config in self.required_indexes:
                if not self.check_index_exists_and_built(index_config.name, index_config.bucket):
                    return False
            return True
        except Exception as e:
            self.logger.warning(f"⚠️ Error checking index status: {e}")
            return False

    def _log_final_index_status(
        self, index_names: List[str], built_indexes: set
    ) -> None:
        """Log the final status of index building."""
        if len(built_indexes) == len(index_names):
            self.logger.info("🎉 All indexes have been built successfully!")
        else:
            remaining = set(index_names) - built_indexes
            self.logger.warning(f"⚠️ Some indexes may still be building: {remaining}")
            self.logger.warning(
                "You may need to wait longer, you can check the Couchbase UI for index status."
            )

    def build_deferred_indexes(self) -> None:
        """Build all deferred indexes in a single operation (much faster than building during creation)."""
        self.logger.info("🔨 Building deferred indexes...")

        # Check which indexes need building
        indexes_to_build_by_bucket = self._get_indexes_needing_build()

        if not indexes_to_build_by_bucket:
            self.logger.info("✅ All indexes are already built")
            return

        # Build all indexes per bucket in one command
        for bucket_name, index_names in indexes_to_build_by_bucket.items():
            self._build_indexes_for_bucket(bucket_name, index_names)

        # Wait for all indexes to be built
        all_index_names = [name for names in indexes_to_build_by_bucket.values() for name in names]
        if all_index_names:
            self._wait_for_indexes_to_build(all_index_names)

    def _get_indexes_needing_build(self) -> Dict[str, List[str]]:
        """Get indexes that exist but need building, grouped by bucket."""
        indexes_by_bucket = {}

        for index_config in self.required_indexes:
            if index_config.defer_build:
                # Check if index exists but is not built
                if self._index_exists_but_not_built(index_config.name, index_config.bucket):
                    if index_config.bucket not in indexes_by_bucket:
                        indexes_by_bucket[index_config.bucket] = []
                    indexes_by_bucket[index_config.bucket].append(index_config.name)

        return indexes_by_bucket

    def _index_exists_but_not_built(self, index_name: str, bucket_name: str) -> bool:
        """Check if an index exists but is not yet built (deferred state)."""
        try:
            query = f"""
            SELECT idx.state
            FROM system:indexes idx
            WHERE idx.name = '{index_name}' AND idx.keyspace_id = '{bucket_name}'
            """
            result = self.connection.sync_cluster.query(query)
            rows = list(result)

            if not rows:
                return False

            state = rows[0]["state"]
            # States: 'deferred', 'building', 'online'
            return state in ['deferred', 'building']
        except Exception as e:
            self.logger.warning(f"⚠️ Error checking index {index_name}: {e}")
            return False

    def _build_indexes_for_bucket(
        self, bucket_name: str, index_names: List[str]
    ) -> None:
        """Build multiple deferred indexes for a bucket in one operation."""
        try:
            # Build all indexes for this bucket at once
            index_list = ", ".join(index_names)
            build_statement = f"BUILD INDEX ON {bucket_name}({index_list})"

            self.logger.info(
                f"🔨 Building {len(index_names)} indexes for bucket '{bucket_name}'..."
            )
            self.connection.sync_cluster.query(build_statement).execute()
            self.logger.info(f"✅ Started building indexes for '{bucket_name}'")
        except Exception as e:
            # If batch build fails, try building individually
            self.logger.warning(
                f"⚠️ Batch build failed for '{bucket_name}', trying individually: {e}"
            )
            for index_name in index_names:
                try:
                    build_statement = f"BUILD INDEX ON {bucket_name}({index_name})"
                    self.connection.sync_cluster.query(build_statement).execute()
                except Exception as individual_error:
                    self.logger.error(
                        f"❌ Failed to build index '{index_name}': {individual_error}"
                    )
