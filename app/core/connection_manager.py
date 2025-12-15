"""
WebSocket connection management for a single worker.

This module handles all WebSocket connections for a worker process,
including connection lifecycle, broadcasting, and state synchronization.
"""

import asyncio
import json
import logging
from typing import Set, Dict, Any

from fastapi import WebSocket

from app.core.state_manager import StateManager

logger = logging.getLogger(__name__)


class ConnectionManager:
    """
    Manages WebSocket connections for a single worker process.

    This class is responsible for:
    - Accepting and tracking WebSocket connections
    - Broadcasting messages to all connected clients
    - Synchronizing connection count with StateManager
    - Gracefully closing connections during shutdown

    Attributes:
        worker_id: Unique identifier for this worker
        state_manager: Manager for multi-worker coordination
        _active: Set of currently active WebSocket connections
        _lock: Asyncio lock for thread-safe operations
    """

    def __init__(self, worker_id: str, state_manager: StateManager) -> None:
        """
        Initialize connection manager for a worker.

        Args:
            worker_id: Unique identifier for this worker process
            state_manager: State manager for multi-worker coordination
        """
        self.worker_id = worker_id
        self.state_manager = state_manager
        self._active: Set[WebSocket] = set()
        self._lock = asyncio.Lock()

        logger.info(f"ConnectionManager initialized for worker {worker_id}")

    async def connect(self, websocket: WebSocket) -> None:
        """
        Accept and register a new WebSocket connection.

        This method:
        1. Accepts the WebSocket handshake
        2. Adds the connection to the active set
        3. Updates the connection count in shared state

        Args:
            websocket: The WebSocket connection to register

        Raises:
            Exception: If accepting the connection fails
        """
        await websocket.accept()

        async with self._lock:
            self._active.add(websocket)
            count = len(self._active)

        # Update shared state with new count
        await asyncio.to_thread(
            self.state_manager.update_worker_connection_count,
            count
        )

        logger.info(
            f"Client connected to worker {self.worker_id}. "
            f"Local connections: {count}"
        )

    async def disconnect(self, websocket: WebSocket) -> None:
        """
        Unregister a WebSocket connection.

        This method:
        1. Removes the connection from the active set
        2. Updates the connection count in shared state

        Args:
            websocket: The WebSocket connection to unregister
        """
        async with self._lock:
            self._active.discard(websocket)
            count = len(self._active)

        # Update shared state with new count
        await asyncio.to_thread(
            self.state_manager.update_worker_connection_count,
            count
        )

        logger.info(
            f"Client disconnected from worker {self.worker_id}. "
            f"Local connections: {count}"
        )

    async def get_local_count(self) -> int:
        """
        Get the number of connections on this worker.

        Returns:
            Number of active WebSocket connections on this worker
        """
        async with self._lock:
            return len(self._active)

    async def get_total_count(self) -> int:
        """
        Get the total number of connections across all workers.

        This reads connection counts from all workers via the StateManager.

        Returns:
            Total number of active WebSocket connections across all workers
        """
        try:
            return await asyncio.to_thread(
                self.state_manager.get_total_connection_count
            )
        except Exception as e:
            logger.error(f"Failed to get total connection count: {e}")
            # Fallback to local count if shared state is unavailable
            return await self.get_local_count()

    async def broadcast(self, payload: Dict[str, Any]) -> int:
        """
        Broadcast a message to all connected clients on this worker.

        This method:
        1. Serializes the payload to JSON
        2. Sends to all active connections
        3. Handles send failures by disconnecting failed clients

        Args:
            payload: Dictionary containing the message to broadcast

        Returns:
            Number of clients that successfully received the message
        """
        # Serialize message once
        try:
            message = json.dumps(payload, ensure_ascii=False)
        except (TypeError, ValueError) as e:
            logger.error(f"Failed to serialize broadcast payload: {e}")
            return 0

        # Get snapshot of current connections
        async with self._lock:
            targets = list(self._active)

        # Send to all clients
        delivered = 0
        failed_connections = []

        for websocket in targets:
            try:
                await websocket.send_text(message)
                delivered += 1
            except Exception as e:
                logger.warning(f"Failed to send to client: {e}")
                failed_connections.append(websocket)

        # Clean up failed connections
        for websocket in failed_connections:
            await self.disconnect(websocket)

        logger.debug(
            f"Broadcast delivered to {delivered}/{len(targets)} clients "
            f"on worker {self.worker_id}"
        )

        return delivered

    async def close_all(
            self,
            code: int = 1012,
            reason: str = "server shutdown"
    ) -> None:
        """
        Close all active WebSocket connections.

        This is called during forced shutdown when the timeout is reached.
        All connections are closed with the specified close code and reason.

        Args:
            code: WebSocket close code (1012 = Service Restart)
            reason: Human-readable close reason
        """
        async with self._lock:
            targets = list(self._active)
            connection_count = len(targets)

        logger.warning(
            f"Force closing {connection_count} connections "
            f"on worker {self.worker_id}"
        )

        # Close all connections
        for websocket in targets:
            try:
                await websocket.close(code=code, reason=reason)
            except Exception as e:
                logger.debug(f"Error closing WebSocket: {e}")
            finally:
                # Ensure cleanup even if close fails
                await self.disconnect(websocket)

        logger.info(f"All connections closed on worker {self.worker_id}")

    async def cleanup(self) -> None:
        """
        Clean up connection manager state on shutdown.

        This removes the worker's connection count from shared state
        so other workers don't include this worker in calculations.
        """
        await asyncio.to_thread(self.state_manager.cleanup_worker_state)
        logger.info(f"ConnectionManager cleanup complete for worker {self.worker_id}")
