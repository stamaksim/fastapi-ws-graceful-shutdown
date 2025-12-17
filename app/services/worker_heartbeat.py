"""
Worker heartbeat service.

This module implements a background service responsible for periodically
updating the current worker's connection count in shared filesystem-based
state. The heartbeat mechanism ensures that:

- Active workers remain visible during long-lived WebSocket sessions
- Global connection totals across all workers remain accurate
- Stale or crashed workers can be detected and ignored during shutdown

The service is especially important in multi-worker deployments
(uvicorn --workers > 1), where each worker runs in a separate process.
"""

import asyncio
import logging

from app.config import settings
from app.core.connection_manager import ConnectionManager

logger = logging.getLogger(__name__)


class WorkerHeartbeatService:
    """
    Periodically refreshes this worker's connection count in shared state.

    The service runs as an asyncio background task and writes the current
    local WebSocket connection count to shared storage at a fixed interval.
    This prevents worker state from becoming stale and allows other workers
    to make correct shutdown and coordination decisions.
    """

    def __init__(
        self,
        connection_manager: ConnectionManager,
        interval_seconds: int | None = None,
    ) -> None:
        """
        Initialize the heartbeat service.

        Args:
            connection_manager:
                Manages local WebSocket connections and provides
                access to the shared state manager.
            interval_seconds:
                Optional override for heartbeat interval in seconds.
                Defaults to settings.WORKER_HEARTBEAT_SECONDS.
        """
        self.connection_manager = connection_manager
        self.interval_seconds = (
            interval_seconds or settings.WORKER_HEARTBEAT_SECONDS
        )
        self._stop_event = asyncio.Event()
        self._task: asyncio.Task | None = None

    async def _loop(self) -> None:
        """
        Heartbeat loop executed in a background asyncio task.

        Periodically:
        - Reads the local WebSocket connection count
        - Updates the per-worker connection count in shared state

        The loop exits when:
        - A stop signal is received
        - The task is cancelled
        """
        logger.info(
            "WorkerHeartbeatService started (interval=%ss)",
            self.interval_seconds,
        )
        try:
            while not self._stop_event.is_set():
                # Retrieve the current number of active connections
                count = await self.connection_manager.get_local_count()

                # Update shared worker state in a thread to avoid blocking the event loop
                try:
                    await asyncio.to_thread(
                        self.connection_manager.state_manager.update_worker_connection_count,
                        count,
                    )
                except Exception as e:
                    logger.warning(
                        "Heartbeat failed to update worker state: %s",
                        e,
                    )

                # Wait for either a stop signal or the next heartbeat interval
                try:
                    await asyncio.wait_for(
                        self._stop_event.wait(),
                        timeout=self.interval_seconds,
                    )
                    break
                except asyncio.TimeoutError:
                    continue
        except asyncio.CancelledError:
            # Allow task cancellation to propagate correctly
            raise
        finally:
            logger.info("WorkerHeartbeatService stopped")

    def start(self) -> None:
        """
        Start the heartbeat service.

        Creates and schedules the background asyncio task.
        Raises RuntimeError if the service is already running.
        """
        if self._task is not None and not self._task.done():
            raise RuntimeError("WorkerHeartbeatService is already running")

        self._stop_event.clear()
        self._task = asyncio.create_task(self._loop())

    async def stop(self) -> None:
        """
        Stop the heartbeat service gracefully.

        Signals the background task to exit and waits briefly
        for completion. If the task does not stop within the
        timeout, it is force-cancelled.
        """
        if self._task is None:
            return

        logger.info("Stopping WorkerHeartbeatService...")
        self._stop_event.set()

        try:
            await asyncio.wait_for(self._task, timeout=3)
        except asyncio.TimeoutError:
            # Force cancellation if graceful stop times out
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        finally:
            self._task = None
