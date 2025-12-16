import os
from pathlib import Path
from typing import Final


class Settings:
    SHUTDOWN_TIMEOUT_SECONDS: Final[int] = int(
        os.getenv("SHUTDOWN_TIMEOUT_SECONDS", str(30 * 60))
    )

    STATE_DIR: Final[Path] = Path(
        os.getenv("STATE_DIR", "/tmp/ws_server_state")
    )

    NOTIFICATION_INTERVAL_SECONDS: Final[int] = int(
        os.getenv("NOTIFICATION_INTERVAL_SECONDS", "10")
    )

    WORKER_ID: Final[str] = str(os.getpid())

    STALE_WORKER_THRESHOLD_SECONDS: Final[int] = int(
        os.getenv("STALE_WORKER_THRESHOLD_SECONDS", "10")
    )

    SHUTDOWN_CHECK_INTERVAL_SECONDS: Final[int] = int(
        os.getenv("SHUTDOWN_CHECK_INTERVAL_SECONDS", "5")
    )

    WORKER_HEARTBEAT_SECONDS: Final[int] = int(
        os.getenv("WORKER_HEARTBEAT_SECONDS", "2")
    )

    @classmethod
    def ensure_state_dir(cls) -> None:
        cls.STATE_DIR.mkdir(parents=True, exist_ok=True)


settings = Settings()
