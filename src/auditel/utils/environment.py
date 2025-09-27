"""Environment detection utilities."""

import os
import sys


def is_docker_environment() -> bool:
    """
    Detect if running in a Docker container.

    Returns:
        bool: True if running in Docker, False otherwise.
    """
    if os.environ.get("DOCKER_HEALTHCHECK"):
        return True

    if os.path.exists("/.dockerenv"):
        return True

    if not sys.stdout.isatty():
        return True

    return False
