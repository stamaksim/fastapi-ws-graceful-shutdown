"""
WebSocket endpoint implementation.

This module defines the WebSocket endpoint that clients connect to
for real-time bidirectional communication.
"""

import asyncio
import json
import logging
import time

from fastapi import WebSocket, WebSocketDisconnect

from app.config import settings
from app.core.connection_manager import ConnectionManager

logger = logging.getLogger(__name__)


async def websocket_endpoint(
        websocket: WebSocket,
        connection_manager: ConnectionManager
) -> None:
    """
    Handle WebSocket connections.

    This endpoint:
    1. Checks if server is accepting connections (rejects during shutdown)
    2. Registers the connection with the connection manager
    3. Handles incoming messages with echo functionality
    4. Cleans up on disconnection

    Args:
        websocket: The WebSocket connection
        connection_manager: Manager for tracking connections
    """
    # Check if we're accepting new connections
    is_accepting = await asyncio.to_thread(
        connection_manager.state_manager.is_accepting_connections
    )

    if not is_accepting:
        # Server is shutting down, reject new connections
        logger.info(
            f"Rejected WebSocket connection from {websocket.client} "
            "during shutdown"
        )
        await websocket.accept()
        await websocket.close(
            code=1012,
            reason="server is shutting down"
        )
        return

    # Accept and register the connection
    await connection_manager.connect(websocket)

    try:
        # Message handling loop
        while True:
            # Wait for message from client
            message = await websocket.receive_text()

            logger.debug(
                f"Received message from client on worker {settings.WORKER_ID}: "
                f"{message[:100]}..."  # Log first 100 chars
            )

            # Echo the message back with metadata
            response = {
                "type": "echo",
                "message": message,
                "worker_id": settings.WORKER_ID,
                "ts": time.time()
            }

            await websocket.send_text(
                json.dumps(response, ensure_ascii=False)
            )

    except WebSocketDisconnect:
        logger.info(
            f"Client disconnected from worker {settings.WORKER_ID} "
            f"(normal closure)"
        )

    except Exception as e:
        logger.error(
            f"Error in WebSocket handler on worker {settings.WORKER_ID}: {e}",
            exc_info=True
        )

    finally:
        # Always clean up the connection
        await connection_manager.disconnect(websocket)
