"""
Application configuration module.

This module centralizes all configuration settings for the WebSocket server,
including shutdown timeouts, state management paths, and other configurable parameters.
"""

import os
from pathlib import Path
from typing import Final


class Settings:
    """
    Application settings loaded from environment variables.

    Attributes:
        SHUTDOWN_TIMEOUT_SECONDS: Maximum time to wait for graceful shutdown (default: 30 minutes)
        STATE_DIR: Directory for storing multi-worker coordination state
        NOTIFICATION_INTERVAL_SECONDS: Interval between periodic notifications
        WORKER_ID: Unique identifier for this worker process (PID)
        STALE_WORKER_THRESHOLD_SECONDS: Time after which worker state is considered stale
    """

    # Graceful shutdown timeout (default: 30 minutes)
    SHUTDOWN_TIMEOUT_SECONDS: Final[int] = int(
        os.getenv("SHUTDOWN_TIMEOUT_SECONDS", str(30 * 60))
    )

    # Directory for multi-worker state coordination
    STATE_DIR: Final[Path] = Path(
        os.getenv("STATE_DIR", "/tmp/ws_server_state")
    )

    # Notification interval (default: 10 seconds)
    NOTIFICATION_INTERVAL_SECONDS: Final[int] = int(
        os.getenv("NOTIFICATION_INTERVAL_SECONDS", "10")
    )

    # Unique worker identifier (process ID)
    WORKER_ID: Final[str] = str(os.getpid())

    # Threshold for considering worker state stale (default: 10 seconds)
    STALE_WORKER_THRESHOLD_SECONDS: Final[int] = int(
        os.getenv("STALE_WORKER_THRESHOLD_SECONDS", "10")
    )

    # Shutdown check interval (default: 5 seconds)
    SHUTDOWN_CHECK_INTERVAL_SECONDS: Final[int] = int(
        os.getenv("SHUTDOWN_CHECK_INTERVAL_SECONDS", "5")
    )

    @classmethod
    def ensure_state_dir(cls) -> None:
        """
        Ensure state directory exists.

        Creates the directory if it doesn't exist. This is called during
        application startup to prepare the file system for state coordination.

        Raises:
            OSError: If directory creation fails due to permissions or other issues
        """
        cls.STATE_DIR.mkdir(parents=True, exist_ok=True)


# Global settings instance
settings = Settings()
