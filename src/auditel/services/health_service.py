"""Health check service for external dependencies."""

import logging
import time

import requests

from ..config.settings import CouchbaseConfig


class HealthService:
    """Service for checking health of external dependencies."""

    def __init__(self, config: CouchbaseConfig):
        """
        Initialize health service.

        Args:
            config: Couchbase configuration
        """
        self.config = config
        self.logger = logging.getLogger(__name__)

    def wait_for_couchbase(self, timeout: int = 120, interval: int = 2) -> bool:
        """
        Wait for Couchbase to be ready and responsive.

        Args:
            timeout: Maximum time to wait in seconds
            interval: Check interval in seconds

        Returns:
            True if Couchbase becomes ready, False if timeout
        """
        self.logger.info("🔄 Waiting for Couchbase to be ready...")

        start_time = time.time()
        while time.time() - start_time < timeout:
            if self._check_couchbase_health():
                self.logger.info("✅ Couchbase is ready!")
                return True
            time.sleep(interval)

        self.logger.error(f"❌ Couchbase not ready after {timeout} seconds")
        return False

    def _check_couchbase_health(self) -> bool:
        """
        Check if Couchbase is healthy.

        Returns:
            True if healthy, False otherwise
        """
        try:
            response = requests.get(
                self.config.admin_url,
                auth=(self.config.username, self.config.password),
                timeout=5,
            )
            return response.status_code == 200
        except Exception:
            return False

    def get_couchbase_status(self) -> dict:
        """
        Get detailed Couchbase status information.

        Returns:
            Dictionary with status information
        """
        try:
            response = requests.get(
                self.config.admin_url,
                auth=(self.config.username, self.config.password),
                timeout=5,
            )

            if response.status_code == 200:
                return {
                    "status": "healthy",
                    "response_time_ms": response.elapsed.total_seconds() * 1000,
                    "url": self.config.admin_url,
                }
            else:
                return {
                    "status": "unhealthy",
                    "status_code": response.status_code,
                    "url": self.config.admin_url,
                }
        except requests.RequestException as e:
            return {"status": "error", "error": str(e), "url": self.config.admin_url}
