import os
from pathlib import Path
from typing import Final


class Settings:
    """
    Application configuration loaded from environment variables.

    This class centralizes all runtime configuration related to:
    - graceful shutdown behavior
    - multi-worker coordination
    - periodic notifications
    - worker heartbeat and liveness checks

    All values are read once at startup and treated as immutable constants.
    """

    #: Maximum time (in seconds) to wait for all WebSocket connections
    #: across all workers to close during graceful shutdown.
    #: Default: 1800 seconds (30 minutes)
    SHUTDOWN_TIMEOUT_SECONDS: Final[int] = int(
        os.getenv("SHUTDOWN_TIMEOUT_SECONDS", str(30 * 60))
    )

    #: Directory used for filesystem-based shared state between workers.
    #: Stores accepting flag, shutdown start timestamp,
    #: and per-worker connection count files.
    #: Default: /tmp/ws_server_state
    STATE_DIR: Final[Path] = Path(
        os.getenv("STATE_DIR", "/tmp/ws_server_state")
    )

    #: Interval (in seconds) between periodic test notifications
    #: sent to all connected WebSocket clients.
    #: Default: 10 seconds
    NOTIFICATION_INTERVAL_SECONDS: Final[int] = int(
        os.getenv("NOTIFICATION_INTERVAL_SECONDS", "10")
    )

    #: Unique identifier for the current worker process.
    #: Uses the process ID to avoid collisions across workers.
    WORKER_ID: Final[str] = str(os.getpid())

    #: Time threshold (in seconds) after which a worker state file
    #: is considered stale if not refreshed by heartbeat updates.
    #: Used to detect crashed or unresponsive workers.
    #: Default: 10 seconds
    STALE_WORKER_THRESHOLD_SECONDS: Final[int] = int(
        os.getenv("STALE_WORKER_THRESHOLD_SECONDS", "10")
    )

    #: Interval (in seconds) at which workers re-check
    #: global shutdown progress and connection counts.
    #: Default: 5 seconds
    SHUTDOWN_CHECK_INTERVAL_SECONDS: Final[int] = int(
        os.getenv("SHUTDOWN_CHECK_INTERVAL_SECONDS", "5")
    )

    #: Interval (in seconds) for worker heartbeat updates.
    #: Each worker periodically refreshes its connection count
    #: file to keep its state marked as alive.
    #: Default: 2 seconds
    WORKER_HEARTBEAT_SECONDS: Final[int] = int(
        os.getenv("WORKER_HEARTBEAT_SECONDS", "2")
    )

    @classmethod
    def ensure_state_dir(cls) -> None:
        """
        Ensure that the shared state directory exists.

        This method is called during application startup to guarantee
        that the filesystem location used for multi-worker coordination
        is present and writable before any worker attempts to read or
        write shared state files.
        """
        cls.STATE_DIR.mkdir(parents=True, exist_ok=True)


# Singleton-style settings instance used across the application
settings = Settings()
