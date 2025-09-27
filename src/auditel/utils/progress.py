"""Progress tracking utilities for Docker and local environments."""

from typing import Any, Optional

from tqdm import tqdm
from tqdm.asyncio import tqdm as atqdm

from .environment import is_docker_environment


class ServerTqdm(tqdm):
    """Custom tqdm class that works in Docker containers without TTY."""

    def __init__(self, *args, **kwargs):
        """Initialize with Docker environment detection."""
        self.is_server = is_docker_environment()
        super().__init__(*args, **kwargs)

    def update(self, n: float | None = 1) -> Optional[bool]:
        """Update progress and print in Docker environment."""
        n = n or 1
        result = super().update(n)

        if result and self.is_server:
            print(f"{self}")

        return result

    def display(self, msg: Optional[str] = None, pos: Optional[int] = None) -> None:
        """Override display for server environment."""
        if not self.is_server:
            return super().display(msg, pos)
        return None


class ServerAsyncTqdm(atqdm):
    """Custom async tqdm class that works in Docker containers without TTY."""

    def __init__(self, *args, **kwargs):
        """Initialize with Docker environment detection."""
        self.is_server = is_docker_environment()
        super().__init__(*args, **kwargs)

    def update(self, n: float | None = 1) -> Optional[bool]:
        n = n or 1
        """Update progress and print in Docker environment."""
        result = super().update(n)

        if result and self.is_server:
            print(f"{self}")

        return result

    def display(self, msg: Optional[str] = None, pos: Optional[int] = None) -> None:
        """Override display for server environment."""
        if not self.is_server:
            return super().display(msg, pos)
        return None


def create_progress_bar(total: int, description: str, **kwargs: Any) -> ServerAsyncTqdm:
    """
    Create a progress bar for async operations.

    Args:
        total: Total number of items
        description: Description of the operation
        **kwargs: Additional arguments for tqdm

    Returns:
        Configured async progress bar
    """
    defaults = {
        "unit": "docs",
        "unit_scale": True,
        "colour": "green",
        "dynamic_ncols": True,
        "leave": True,
    }
    defaults.update(kwargs)

    return ServerAsyncTqdm(total=total, desc=description, **defaults)


def create_sync_progress_bar(total: int, description: str, **kwargs: Any) -> ServerTqdm:
    """
    Create a progress bar for synchronous operations.

    Args:
        total: Total number of items
        description: Description of the operation
        **kwargs: Additional arguments for tqdm

    Returns:
        Configured sync progress bar
    """
    defaults = {
        "unit": "docs",
        "unit_scale": True,
        "colour": "blue",
        "dynamic_ncols": True,
        "leave": True,
    }
    defaults.update(kwargs)

    return ServerTqdm(total=total, desc=description, **defaults)
