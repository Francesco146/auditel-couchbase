"""Main application orchestrator."""

import time
from typing import Optional

from .benchmark.benchmarker import Benchmarker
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
        self.benchmarker = Benchmarker(self.config)

    async def run(self) -> None:
        """Run the complete data import process."""
        self.logger.info("🚀 Starting Auditel Couchbase import")
        total_start_time = time.time()

        try:
            # Wait for Couchbase to be ready
            if not self.health_service.wait_for_couchbase():
                raise RuntimeError("Couchbase is not ready")

            # Set up buckets
            should_import = await self.import_service.setup_buckets()
            import_time = 0
            index_time = 0
            benchmark_time = 0

            if should_import:
                # Create deferred indexes before import
                self.logger.info("🔍 Creating deferred indexes...")
                index_create_start = time.time()
                self.import_service.create_deferred_indexes()
                index_create_time = time.time() - index_create_start
                self.logger.info(f"⏱️  Index definitions created in {index_create_time:.2f} seconds")

                # Import all data
                self.logger.info("📊 Starting data import phase...")
                import_start_time = time.time()
                await self.import_service.import_all_data()
                import_time = time.time() - import_start_time

                # Run benchmarks WITHOUT indexes
                try:
                    bench_time, _ = self.benchmarker.run_benchmark_without_indexes(
                        warmup=1, runs=5, concurrency=1
                    )
                    benchmark_time += bench_time
                except RuntimeError as e:
                    self.logger.warning(f"⚠️  {e}")

                # Build indexes after import
                self.logger.info("🔨 Building indexes from imported data...")
                index_build_start = time.time()
                self.import_service.build_indexes()
                index_time = time.time() - index_build_start

                # Run benchmarks WITH indexes
                bench_time, _ = self.benchmarker.run_benchmark_with_indexes(
                    warmup=1, runs=5, concurrency=1
                )
                benchmark_time += bench_time
            else:
                # Data already exists
                self.logger.info("📊 Data already exists, running benchmarks...")

                # Run benchmarks WITHOUT indexes
                try:
                    bench_time, _ = self.benchmarker.run_benchmark_without_indexes(
                        warmup=1, runs=5, concurrency=1
                    )
                    benchmark_time += bench_time
                except RuntimeError as e:
                    self.logger.warning(f"⚠️  {e}")

                # Ensure indexes exist and are built
                self.logger.info("🔍 Verifying indexes...")
                index_start_time = time.time()
                self.import_service.verify_indexes()
                index_time = time.time() - index_start_time

                # Run benchmarks WITH indexes
                bench_time, _ = self.benchmarker.run_benchmark_with_indexes(
                    warmup=1, runs=5, concurrency=1
                )
                benchmark_time += bench_time

            total_time = time.time() - total_start_time
            self._log_completion_times(import_time, index_time, benchmark_time, total_time)

        except Exception as e:
            self.logger.error(f"❌ Application failed: {e}")
            raise

        finally:
            # Clean up connections
            self.connection.close()

    def _log_completion_times(
        self, import_time: float, index_time: float, benchmark_time: float, total_time: float
    ) -> None:
        """Log completion times in a readable format."""

        def format_time(seconds: float) -> str:
            if seconds < 60:
                return f"{seconds:.2f} seconds"
            else:
                return f"{seconds / 60:.2f} minutes"

        self.logger.info("🎉 Import, indexing, and benchmarking completed successfully!")
        if import_time > 0:
            self.logger.info(f"⏱️  Data import time: {format_time(import_time)}")
        if index_time > 0:
            self.logger.info(f"⏱️  Index building time: {format_time(index_time)}")
        if benchmark_time > 0:
            self.logger.info(f"⏱️  Benchmark time: {format_time(benchmark_time)}")
        self.logger.info(f"⏱️  Total time: {format_time(total_time)}")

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
