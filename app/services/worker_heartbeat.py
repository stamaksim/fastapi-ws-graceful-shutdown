"""
Worker heartbeat service.

Keeps the worker state "fresh" in shared storage so multi-worker totals remain correct.
"""

import asyncio
import logging

from app.config import settings
from app.core.connection_manager import ConnectionManager

logger = logging.getLogger(__name__)


class WorkerHeartbeatService:
    """
    Periodically refreshes this worker's connection count in shared state.
    """

    def __init__(
        self,
        connection_manager: ConnectionManager,
        interval_seconds: int | None = None,
    ) -> None:
        self.connection_manager = connection_manager
        self.interval_seconds = interval_seconds or settings.WORKER_HEARTBEAT_SECONDS
        self._stop_event = asyncio.Event()
        self._task: asyncio.Task | None = None

    async def _loop(self) -> None:
        logger.info(
            "WorkerHeartbeatService started (interval=%ss)",
            self.interval_seconds,
        )
        try:
            while not self._stop_event.is_set():
                count = await self.connection_manager.get_local_count()

                try:
                    await asyncio.to_thread(
                        self.connection_manager.state_manager.update_worker_connection_count,
                        count,
                    )
                except Exception as e:
                    logger.warning("Heartbeat failed to update worker state: %s", e)

                try:
                    await asyncio.wait_for(
                        self._stop_event.wait(),
                        timeout=self.interval_seconds,
                    )
                    break
                except asyncio.TimeoutError:
                    continue
        except asyncio.CancelledError:
            raise
        finally:
            logger.info("WorkerHeartbeatService stopped")

    def start(self) -> None:
        if self._task is not None and not self._task.done():
            raise RuntimeError("WorkerHeartbeatService is already running")
        self._stop_event.clear()
        self._task = asyncio.create_task(self._loop())

    async def stop(self) -> None:
        if self._task is None:
            return

        logger.info("Stopping WorkerHeartbeatService...")
        self._stop_event.set()

        try:
            await asyncio.wait_for(self._task, timeout=3)
        except asyncio.TimeoutError:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        finally:
            self._task = None
