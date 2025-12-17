"""
Graceful shutdown coordination logic.

This module implements the graceful shutdown mechanism that ensures
the service stops cleanly when there are no active connections or
when the timeout is reached.
"""

import asyncio
import logging
import time
from typing import Optional

from app.config import settings
from app.core.connection_manager import ConnectionManager

logger = logging.getLogger(__name__)


class ShutdownCoordinator:
    """
    Coordinates graceful shutdown across multiple workers.

    This class implements the shutdown logic:
    1. Stop accepting new connections
    2. Wait for existing connections to close
    3. Force close after timeout

    Attributes:
        connection_manager: Manager for this worker's connections
        timeout_seconds: Maximum time to wait for graceful shutdown
    """

    def __init__(
        self,
        connection_manager: ConnectionManager,
        timeout_seconds: Optional[int] = None,
    ) -> None:
        """
        Initialize shutdown coordinator.

        Args:
            connection_manager: The connection manager to coordinate
            timeout_seconds: Timeout in seconds (defaults to config value)
        """
        self.connection_manager = connection_manager
        self.timeout_seconds = (
            timeout_seconds or settings.SHUTDOWN_TIMEOUT_SECONDS
        )

        logger.info(
            f"ShutdownCoordinator initialized with {
                self.timeout_seconds
            }s timeout"
        )

    async def wait_for_connections_to_close(self) -> None:
        """
        Wait for all WebSocket connections to close gracefully.

        This method:
        1. Records the shutdown start time (first worker to call wins)
        2. Periodically checks connection count across all workers
        3. Returns when all connections are closed OR timeout is reached
        4. Forces connection closure if timeout is reached

        The shutdown is coordinated across all workers using shared state,
        ensuring all workers respect the same timeout deadline.
        """
        state_manager = self.connection_manager.state_manager

        # Get or set shutdown start time
        shutdown_start = await asyncio.to_thread(
            state_manager.get_shutdown_start_time
        )

        if shutdown_start is None:
            shutdown_start = time.time()
            await asyncio.to_thread(
                state_manager.set_shutdown_start_time, shutdown_start
            )
            logger.info(f"Shutdown initiated at {shutdown_start}")
        else:
            logger.info(
                f"Joining ongoing shutdown started at {shutdown_start}"
            )

        deadline = shutdown_start + self.timeout_seconds

        # Monitor connections until they're all closed or timeout
        while True:
            current_time = time.time()

            # Get connection counts
            local_count = await self.connection_manager.get_local_count()
            total_count = await self.connection_manager.get_total_count()

            # Calculate time remaining
            remaining_seconds = max(0, int(deadline - current_time))

            logger.info(
                f"Graceful shutdown progress: "
                f"local_connections={local_count}, "
                f"total_connections={total_count}, "
                f"remaining={remaining_seconds}s"
            )

            # Check if we're done
            if total_count == 0:
                logger.info(
                    "All WebSocket clients disconnected across all workers. "
                    "Proceeding to stop."
                )
                return

            # Check if timeout reached
            if current_time >= deadline:
                logger.warning(
                    f"Graceful shutdown timeout ({self.timeout_seconds}s) reached. "
                    f"Force closing {local_count} remaining local connections."
                )
                await self.connection_manager.close_all(
                    code=1012, reason="graceful shutdown timeout"
                )
                return

            # Wait before next check
            await asyncio.sleep(settings.SHUTDOWN_CHECK_INTERVAL_SECONDS)

    async def execute(self) -> None:
        """
        Execute the complete graceful shutdown sequence.

        This is the main entry point for shutdown coordination.
        It orchestrates the entire shutdown process:
        1. Stop accepting new connections
        2. Notify existing clients
        3. Wait for connections to close
        4. Clean up resources
        """
        worker_id = self.connection_manager.worker_id
        state_manager = self.connection_manager.state_manager

        logger.warning(f"Worker {worker_id} shutdown sequence initiated")

        # Step 1: Stop accepting new connections (all workers)
        await asyncio.to_thread(state_manager.set_accepting_connections, False)
        logger.info("Server stopped accepting new WebSocket connections")

        # Step 2: Notify connected clients about shutdown
        notification_count = await self.connection_manager.broadcast(
            {"type": "shutdown", "ts": time.time()}
        )
        logger.info(
            f"Shutdown notification sent to {notification_count} clients"
        )

        # Step 3: Wait for graceful disconnection or timeout
        await self.wait_for_connections_to_close()

        # Step 4: Cleanup
        await self.connection_manager.cleanup()

        logger.info(f"Worker {worker_id} shutdown sequence completed")
