"""
Multi-worker state coordination using file system.

This module provides mechanisms for coordinating state across multiple
worker processes using the file system as a shared state store.
"""

import logging
import time
from typing import Optional

from app.config import settings

logger = logging.getLogger(__name__)


class StateManager:
    """
    Manages shared state across multiple worker processes.

    Uses file system for coordination between workers. This approach works
    well for single-machine deployments and requires no external dependencies.

    Attributes:
        worker_id: Unique identifier for this worker
        accepting_file: Path to file indicating if server accepts connections
        shutdown_start_file: Path to file containing shutdown start timestamp
        worker_count_file: Path to file containing this worker's connection count
    """

    def __init__(self, worker_id: str) -> None:
        """
        Initialize state manager for a worker.

        Args:
            worker_id: Unique identifier for this worker process
        """
        self.worker_id = worker_id
        self.accepting_file = settings.STATE_DIR / "accepting"
        self.shutdown_start_file = settings.STATE_DIR / "shutdown_start"
        self.worker_count_file = (
            settings.STATE_DIR / f"worker_{worker_id}_count"
        )

        logger.info(f"StateManager initialized for worker {worker_id}")

    def is_accepting_connections(self) -> bool:
        """
        Check if server is currently accepting new WebSocket connections.

        During graceful shutdown, this returns False to prevent new connections
        while existing ones are being drained.

        Returns:
            True if server should accept new connections, False otherwise
        """
        try:
            return self.accepting_file.exists()
        except Exception as e:
            logger.error(f"Failed to check accepting state: {e}")
            return True  # Fail open - allow connections if state check fails

    def set_accepting_connections(self, accepting: bool) -> None:
        """
        Set whether server should accept new WebSocket connections.

        This is called during shutdown initiation to stop accepting new
        connections across all workers.

        Args:
            accepting: True to accept connections, False to reject them
        """
        try:
            if accepting:
                self.accepting_file.touch()
                logger.info("Server now accepting connections")
            else:
                self.accepting_file.unlink(missing_ok=True)
                logger.info("Server stopped accepting connections")
        except Exception as e:
            logger.error(f"Failed to set accepting state: {e}")

    def get_shutdown_start_time(self) -> Optional[float]:
        """
        Get the timestamp when graceful shutdown was initiated.

        Returns:
            Unix timestamp of shutdown initiation, or None if not in shutdown
        """
        try:
            if self.shutdown_start_file.exists():
                content = self.shutdown_start_file.read_text().strip()
                return float(content)
        except (ValueError, FileNotFoundError) as e:
            logger.debug(f"No shutdown start time found: {e}")
        except Exception as e:
            logger.error(f"Failed to read shutdown start time: {e}")

        return None

    def set_shutdown_start_time(self, timestamp: float) -> None:
        """
        Record shutdown start time atomically (first writer wins).
        """
        try:
            with self.shutdown_start_file.open("x") as f:  # atomic create
                f.write(str(timestamp))
            logger.info(f"Shutdown start time set to {timestamp}")
        except FileExistsError:
            # Another worker already set it
            return
        except Exception as e:
            logger.error(f"Failed to set shutdown start time: {e}")

    def update_worker_connection_count(self, count: int) -> None:
        """
        Update this worker's connection count in shared state.

        Other workers read these files to calculate total connections
        across all workers.

        Args:
            count: Current number of connections on this worker
        """
        try:
            self.worker_count_file.write_text(str(count))
        except Exception as e:
            logger.error(f"Failed to update connection count: {e}")

    def get_total_connection_count(self) -> int:
        """
        Get total connection count across all active workers.

        Reads count files from all workers and sums them up. Stale files
        (not updated recently) are considered from dead workers and are
        removed.

        Returns:
            Total number of active WebSocket connections across all workers
        """
        try:
            total = 0
            current_time = time.time()
            cutoff = current_time - settings.STALE_WORKER_THRESHOLD_SECONDS

            for count_file in settings.STATE_DIR.glob("worker_*_count"):
                try:
                    # Check if file is stale (worker likely dead)
                    mtime = count_file.stat().st_mtime
                    if mtime < cutoff:
                        logger.debug(
                            f"Skipping stale count file: {count_file.name}"
                        )
                        continue

                    # Read and add to total
                    content = count_file.read_text().strip()
                    if content:
                        count = int(content)
                        total += count
                        logger.debug(
                            f"Worker {count_file.stem}: {count} connections"
                        )

                except (ValueError, FileNotFoundError) as e:
                    logger.debug(
                        f"Skipping invalid count file {count_file}: {e}"
                    )
                except Exception as e:
                    logger.error(f"Error reading count file {count_file}: {e}")

            logger.debug(f"Total connections across all workers: {total}")
            return total

        except Exception as e:
            logger.error(f"Failed to get total connection count: {e}")
            return 0

    def reset_startup_state(self) -> None:
        """
        Reset state that may be left from previous runs/crashes.
        """
        try:
            # If a previous shutdown left this file, a new run must not inherit it
            self.shutdown_start_file.unlink(missing_ok=True)
        except Exception as e:
            logger.error(f"Failed to clear shutdown_start file: {e}")

        # Mark accepting on startup
        self.set_accepting_connections(True)

        # Initialize own count to 0 (useful for clean totals)
        self.update_worker_connection_count(0)

    def cleanup_worker_state(self) -> None:
        """
        Clean up this worker's state files on shutdown.

        Removes the worker's connection count file so other workers don't
        include this worker in total count calculations.
        """
        try:
            self.worker_count_file.unlink(missing_ok=True)
            logger.info(f"Cleaned up state for worker {self.worker_id}")
        except Exception as e:
            logger.error(f"Failed to cleanup worker state: {e}")

    @staticmethod
    def cleanup_all_state() -> None:
        """
        Remove all state files (useful for testing or manual cleanup).

        Warning: This should only be called when no workers are running.
        """
        try:
            for state_file in settings.STATE_DIR.glob("*"):
                state_file.unlink(missing_ok=True)
            logger.info("All state files cleaned up")
        except Exception as e:
            logger.error(f"Failed to cleanup all state: {e}")
