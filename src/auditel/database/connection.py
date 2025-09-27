"""Couchbase connection management."""

import logging
import time
from typing import Optional

import requests
from acouchbase.cluster import Cluster as AsyncCluster
from couchbase.auth import PasswordAuthenticator
from couchbase.cluster import Cluster

from ..config.settings import CouchbaseConfig


class CouchbaseConnection:
    """Manages Couchbase cluster connections."""

    def __init__(self, config: CouchbaseConfig):
        """
        Initialize connection manager.

        Args:
            config: Couchbase configuration
        """
        self.config = config
        self.logger = logging.getLogger(__name__)
        self._sync_cluster: Optional[Cluster] = None
        self._async_cluster: Optional[AsyncCluster] = None
        self._authenticator: Optional[PasswordAuthenticator] = None

    @property
    def authenticator(self) -> PasswordAuthenticator:
        """Get or create authenticator."""
        if self._authenticator is None:
            self._authenticator = PasswordAuthenticator(
                self.config.username, self.config.password
            )
        return self._authenticator

    @property
    def sync_cluster(self) -> Cluster:
        """Get or create synchronous cluster connection."""
        if self._sync_cluster is None:
            self._sync_cluster = Cluster(
                self.config.connection_string, authenticator=self.authenticator
            )
        return self._sync_cluster

    @property
    def async_cluster(self) -> AsyncCluster:
        """Get or create asynchronous cluster connection."""
        if self._async_cluster is None:
            self._async_cluster = AsyncCluster(
                self.config.connection_string, authenticator=self.authenticator
            )
        return self._async_cluster

    def wait_for_readiness(self, timeout: int = 120, interval: int = 2) -> None:
        """
        Wait for Couchbase to be ready.

        Args:
            timeout: Maximum time to wait in seconds
            interval: Check interval in seconds

        Raises:
            TimeoutError: If Couchbase doesn't become ready within timeout
        """
        self.logger.info("🔄 Waiting for Couchbase to be ready...")

        start_time = time.time()
        while time.time() - start_time < timeout:
            try:
                response = requests.get(
                    self.config.admin_url,
                    auth=(self.config.username, self.config.password),
                    timeout=5,
                )
                if response.status_code == 200:
                    self.logger.info("✅ Couchbase is ready!")
                    return
            except Exception:
                pass

            time.sleep(interval)

        raise TimeoutError(f"Couchbase not ready after {timeout} seconds")

    def close(self) -> None:
        """Close all connections."""
        if self._sync_cluster:
            self._sync_cluster = None
        if self._async_cluster:
            self._async_cluster = None
        self.logger.info("🔌 Couchbase connections closed")
