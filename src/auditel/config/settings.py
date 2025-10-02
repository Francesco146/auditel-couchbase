"""Configuration settings for the Auditel project."""

import os
from dataclasses import dataclass
from typing import List


@dataclass
class CouchbaseConfig:
    """Couchbase connection and cluster configuration."""

    host: str = "couchbase"
    username: str = "admin"
    password: str = "admin1234"
    port: int = 8091

    @property
    def connection_string(self) -> str:
        """Get the Couchbase connection string."""
        return f"couchbase://{self.host}"

    @property
    def admin_url(self) -> str:
        """Get the admin console URL."""
        return f"http://{self.host}:{self.port}/pools/default"


@dataclass
class BucketConfig:
    """Individual bucket configuration."""

    name: str
    ram_quota_mb: int


@dataclass
class ImportConfig:
    """Configuration for data import process."""

    batch_size: int = 1000
    max_concurrent_batches: int = 10
    chunk_size: int = 10000
    csv_delimiter: str = ";"
    csv_encoding: str = "utf-8"

    # File paths
    programs_file: str = "data-set/epg_programs.csv"
    channels_file: str = "data-set/epg_channels.csv"
    users_file: str = "data-set/user_demographic_features.csv"
    preferences_file: str = "data-set/user_preferences.csv"
    viewing_logs_file: str = "data-set/log2_3min_groups_clean_timeslot_wdwe.csv"


@dataclass
class AppConfig:
    """Main application configuration."""

    # Bucket configurations
    buckets: List[BucketConfig]

    # Component configurations
    couchbase: CouchbaseConfig
    import_settings: ImportConfig

    # Environment settings
    docker_environment: bool = False
    debug: bool = False

    @classmethod
    def default(cls) -> "AppConfig":
        """Create default configuration."""
        return cls(
            buckets=[
                BucketConfig(name="programs", ram_quota_mb=128),
                BucketConfig(name="users", ram_quota_mb=256),
                BucketConfig(name="viewing_logs", ram_quota_mb=4096),
                BucketConfig(name="channels", ram_quota_mb=128),
            ],
            couchbase=CouchbaseConfig(),
            import_settings=ImportConfig(),
            docker_environment=bool(os.environ.get("DOCKER_HEALTHCHECK")),
            debug=bool(os.environ.get("DEBUG", False)),
        )

    @property
    def total_ram_quota_mb(self) -> int:
        """Calculate total RAM quota for all buckets."""
        return sum(bucket.ram_quota_mb for bucket in self.buckets)

    def get_bucket_config(self, name: str) -> BucketConfig:
        """Get configuration for a specific bucket."""
        for bucket in self.buckets:
            if bucket.name == name:
                return bucket
        raise ValueError(f"Bucket '{name}' not found in configuration")


# Global configuration instance
config = AppConfig.default()
