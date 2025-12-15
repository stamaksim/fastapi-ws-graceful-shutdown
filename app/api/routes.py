"""
HTTP API endpoints.

This module defines REST API endpoints for health checks,
broadcasting messages, and other HTTP operations.
"""

import asyncio
import logging
import time

from fastapi import APIRouter, Depends

from app.config import settings
from app.core.connection_manager import ConnectionManager
from app.models import (
    BroadcastRequest,
    BroadcastResponse,
    HealthResponse
)

logger = logging.getLogger(__name__)

# Router will be included in main app
router = APIRouter()


def get_connection_manager() -> ConnectionManager:
    """
    Dependency injection for connection manager.

    This will be overridden in main.py to provide the actual instance.

    Returns:
        ConnectionManager instance

    Raises:
        RuntimeError: If called before manager is initialized
    """
    raise RuntimeError(
        "ConnectionManager not initialized. "
        "This should be overridden in main.py"
    )


@router.get("/health", response_model=HealthResponse)
async def health_check(
        manager: ConnectionManager = Depends(get_connection_manager)
) -> HealthResponse:
    """
    Health check endpoint.

    Returns current server status including:
    - Worker ID
    - Whether server is accepting connections
    - Number of local connections (this worker)
    - Total connections across all workers

    Args:
        manager: Connection manager (injected)

    Returns:
        Health status information
    """
    # Get accepting status
    is_accepting = await asyncio.to_thread(
        manager.state_manager.is_accepting_connections
    )

    # Get connection counts
    local_count = await manager.get_local_count()
    total_count = await manager.get_total_count()

    logger.debug(
        f"Health check: worker={settings.WORKER_ID}, "
        f"accepting={is_accepting}, "
        f"local={local_count}, total={total_count}"
    )

    return HealthResponse(
        worker_id=settings.WORKER_ID,
        accepting_ws=is_accepting,
        local_connections=local_count,
        total_connections=total_count
    )


@router.post("/broadcast", response_model=BroadcastResponse)
async def broadcast_message(
        request: BroadcastRequest,
        manager: ConnectionManager = Depends(get_connection_manager)
) -> BroadcastResponse:
    """
    Broadcast a message to all WebSocket clients.

    Note: This broadcasts only to clients connected to the worker
    that receives this HTTP request. In a multi-worker setup,
    clients connected to other workers will not receive this message.

    For true multi-worker broadcasting, consider using a pub/sub
    mechanism like Redis.

    Args:
        request: Broadcast request containing the message
        manager: Connection manager (injected)

    Returns:
        Information about the broadcast (delivered count, worker ID)
    """
    logger.info(
        f"Broadcasting message from worker {settings.WORKER_ID}: "
        f"{request.message[:100]}..."
    )

    # Prepare broadcast payload
    payload = {
        "type": "broadcast",
        "message": request.message,
        "worker_id": settings.WORKER_ID,
        "ts": time.time()
    }

    # Broadcast to all connected clients on this worker
    delivered = await manager.broadcast(payload)

    logger.info(
        f"Broadcast delivered to {delivered} clients "
        f"on worker {settings.WORKER_ID}"
    )

    return BroadcastResponse(
        delivered=delivered,
        worker_id=settings.WORKER_ID
    )
