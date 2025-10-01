"""Bucket management operations."""

import asyncio
import logging
from typing import List, Set

from couchbase.exceptions import BucketAlreadyExistsException, KeyspaceNotFoundException
from couchbase.management.buckets import BucketType, CreateBucketSettings

from ..config.settings import BucketConfig
from .connection import CouchbaseConnection


class BucketManager:
    """Manages Couchbase bucket operations."""

    def __init__(self, connection: CouchbaseConnection):
        """
        Initialize bucket manager.

        Args:
            connection: Couchbase connection manager
        """
        self.connection = connection
        self.logger = logging.getLogger(__name__)

    async def create_buckets(self, bucket_configs: List[BucketConfig]) -> None:
        """
        Create buckets from configuration.

        Args:
            bucket_configs: List of bucket configurations
        """
        mgr = self.connection.sync_cluster.buckets()

        for bucket_config in bucket_configs:
            try:
                settings = CreateBucketSettings(
                    name=bucket_config.name,
                    bucket_type=BucketType.COUCHBASE,
                    ram_quota_mb=bucket_config.ram_quota_mb,
                    flush_enabled=True,
                )
                mgr.create_bucket(settings)
                self.logger.info(f"✅ Bucket '{bucket_config.name}' created!")

            except BucketAlreadyExistsException:
                self.logger.warning(f"⚠️ Bucket '{bucket_config.name}' already exists.")

            except Exception as e:
                self.logger.error(
                    f"❌ Error creating bucket '{bucket_config.name}': {e}"
                )

        self.logger.info("⏳ Waiting for buckets to be ready...")
        await asyncio.sleep(3)

    def get_existing_bucket_names(self) -> Set[str]:
        """
        Get names of existing buckets.

        Returns:
            Set of existing bucket names

        Raises:
            Exception: If unable to retrieve bucket list
        """
        try:
            mgr = self.connection.sync_cluster.buckets()
            return {bucket.name for bucket in mgr.get_all_buckets()}
        except KeyspaceNotFoundException:
            # No buckets exist
            return set()
        except Exception as e:
            self.logger.error(f"❌ Error checking existing buckets: {e}")
            raise

    def all_buckets_exist(self, required_bucket_names: Set[str]) -> bool:
        """
        Check if all required buckets exist.

        Args:
            required_bucket_names: Set of required bucket names

        Returns:
            True if all buckets exist, False otherwise
        """
        try:
            existing = self.get_existing_bucket_names()
            return required_bucket_names.issubset(existing)
        except Exception:
            return False

    def all_buckets_non_empty(self, required_bucket_names: Set[str]) -> bool:
        """
        Check if all required buckets are non-empty.

        Args:
            required_bucket_names: Set of required bucket names

        Returns:
            True if all buckets are non-empty, False otherwise
        """
        for bucket_name in required_bucket_names:
            stmt = f"SELECT META().id FROM `{bucket_name}` LIMIT 1;"
            try:
                rows = self.connection.sync_cluster.query(stmt)
                if not list(rows):
                    return False
            except KeyspaceNotFoundException:
                # Bucket does not exist
                return False
            except Exception as e:
                self.logger.error(f"❌ Error checking bucket '{bucket_name}': {e}")
                return False
        return True

    def flush_bucket(self, bucket_name: str) -> None:
        """
        Flush a bucket (delete all documents).

        Args:
            bucket_name: Name of bucket to flush
        """
        try:
            mgr = self.connection.sync_cluster.buckets()
            mgr.flush_bucket(bucket_name)
            self.logger.info(f"🗑️ Bucket '{bucket_name}' flushed")
        except Exception as e:
            self.logger.error(f"❌ Error flushing bucket '{bucket_name}': {e}")
            raise
