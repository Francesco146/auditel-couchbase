"""Main application orchestrator."""

import time
from typing import Optional

from .config.settings import AppConfig
from .database.connection import CouchbaseConnection
from .services.health_service import HealthService
from .services.import_service import ImportService
from .utils.logging import setup_logging


class AuditelApp:
    """Main application orchestrator for Auditel data import."""

    def __init__(self, config: Optional[AppConfig] = None):
        """
        Initialize the application.

        Args:
            config: Application configuration (uses default if None)
        """
        self.config = config or AppConfig.default()
        self.logger = setup_logging("auditel")

        # Initialize services
        self.connection = CouchbaseConnection(self.config.couchbase)
        self.health_service = HealthService(self.config.couchbase)
        self.import_service = ImportService(self.config, self.connection)

    async def run(self) -> None:
        """Run the complete data import process."""
        self.logger.info("🚀 Starting Auditel Couchbase import")
        start_time = time.time()

        try:
            # Wait for Couchbase to be ready
            if not self.health_service.wait_for_couchbase():
                raise RuntimeError("Couchbase is not ready")

            # Set up buckets
            should_import = await self.import_service.setup_buckets()

            if not should_import:
                self.logger.info("🎉 Setup completed successfully!")
                return

            # Import all data
            await self.import_service.import_all_data()

            # Log completion
            total_time = time.time() - start_time
            if total_time < 60:
                time_str = f"{total_time:.2f} seconds"
            else:
                time_str = f"{total_time / 60:.2f} minutes"

            self.logger.info(f"🎉 Import completed successfully in {time_str}!")

        except Exception as e:
            self.logger.error(f"❌ Application failed: {e}")
            raise

        finally:
            # Clean up connections
            self.connection.close()

    def get_status(self) -> dict:
        """
        Get application status information.

        Returns:
            Dictionary with status information
        """
        return {
            "config": {
                "total_ram_quota_mb": self.config.total_ram_quota_mb,
                "buckets": len(self.config.buckets),
                "docker_environment": self.config.docker_environment,
            },
            "couchbase": self.health_service.get_couchbase_status(),
        }
