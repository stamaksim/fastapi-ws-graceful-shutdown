"""
Background notification service.

This module provides periodic notifications to WebSocket clients,
demonstrating real-time push capabilities.
"""

import asyncio
import logging
import time

from app.config import settings
from app.core.connection_manager import ConnectionManager

logger = logging.getLogger(__name__)


class NotificationService:
    """
    Service for sending periodic notifications to WebSocket clients.

    This service runs in the background and sends test notifications
    at regular intervals to all connected clients.

    Attributes:
        connection_manager: Manager for WebSocket connections
        interval_seconds: Time between notifications
        _task: Background task handle
        _stop_event: Event to signal service shutdown
    """

    def __init__(
            self,
            connection_manager: ConnectionManager,
            interval_seconds: int = None
    ) -> None:
        """
        Initialize notification service.

        Args:
            connection_manager: Connection manager to broadcast through
            interval_seconds: Notification interval (defaults to config value)
        """
        self.connection_manager = connection_manager
        self.interval_seconds = (
                interval_seconds or settings.NOTIFICATION_INTERVAL_SECONDS
        )
        self._task: asyncio.Task | None = None
        self._stop_event = asyncio.Event()

        logger.info(
            f"NotificationService initialized with {self.interval_seconds}s interval"
        )

    async def _notification_loop(self) -> None:
        """
        Background loop that sends periodic notifications.

        This loop runs until stop() is called. It sends a test notification
        to all connected clients at regular intervals.
        """
        logger.info("Notification loop started")

        try:
            while not self._stop_event.is_set():
                # Send notification to all connected clients
                delivered = await self.connection_manager.broadcast({
                    "type": "test_notification",
                    "ts": time.time()
                })

                logger.debug(
                    f"Test notification delivered to {delivered} clients "
                    f"on worker {self.connection_manager.worker_id}"
                )

                # Wait for next interval (or until stopped)
                try:
                    await asyncio.wait_for(
                        self._stop_event.wait(),
                        timeout=self.interval_seconds
                    )
                    # If we get here, stop was called
                    break
                except asyncio.TimeoutError:
                    # Timeout means it's time for next notification
                    continue

        except asyncio.CancelledError:
            logger.info("Notification loop cancelled")
            raise
        except Exception as e:
            logger.error(f"Error in notification loop: {e}", exc_info=True)
        finally:
            logger.info("Notification loop stopped")

    def start(self) -> None:
        """
        Start the notification service.

        Creates and starts the background task that sends periodic notifications.

        Raises:
            RuntimeError: If service is already running
        """
        if self._task is not None and not self._task.done():
            raise RuntimeError("NotificationService is already running")

        self._stop_event.clear()
        self._task = asyncio.create_task(self._notification_loop())

        logger.info("NotificationService started")

    async def stop(self) -> None:
        """
        Stop the notification service gracefully.

        Signals the background task to stop and waits for it to complete.
        Safe to call multiple times.
        """
        if self._task is None:
            logger.debug("NotificationService not running, nothing to stop")
            return

        logger.info("Stopping NotificationService...")

        # Signal the loop to stop
        self._stop_event.set()

        # Cancel the task if it doesn't stop gracefully
        self._task.cancel()

        # Wait for the task to complete
        try:
            await self._task
        except asyncio.CancelledError:
            pass

        logger.info("NotificationService stopped")

    def is_running(self) -> bool:
        """
        Check if the notification service is currently running.

        Returns:
            True if service is running, False otherwise
        """
        return self._task is not None and not self._task.done()
