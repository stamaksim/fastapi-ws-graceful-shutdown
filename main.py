"""
WebSocket Server with Graceful Shutdown.

Main application entry point that sets up FastAPI, WebSocket endpoints,
and graceful shutdown coordination for multi-worker deployments.

Usage:
    Single worker:  uvicorn main:app --reload
    Multi-worker:   uvicorn main:app --workers 4
    Custom timeout: SHUTDOWN_TIMEOUT_SECONDS=60 uvicorn main:app
"""

import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, WebSocket

from app.config import settings
from app.core.connection_manager import ConnectionManager
from app.core.state_manager import StateManager
from app.core.shutdown import ShutdownCoordinator
from app.services.notification import NotificationService
from app.api.routes import router, get_connection_manager
from app.api.websocket import websocket_endpoint

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(process)d] %(levelname)s %(name)s - %(message)s"
)
logger = logging.getLogger(__name__)

# Global instances (initialized in lifespan)
connection_manager: ConnectionManager | None = None
notification_service: NotificationService | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    Application lifespan manager.

    Handles startup and shutdown logic:
    - Startup: Initialize state, connection manager, and background services
    - Shutdown: Execute graceful shutdown sequence

    Args:
        app: FastAPI application instance
    """
    global connection_manager, notification_service

    # ===== STARTUP =====
    logger.info("=" * 60)
    logger.info(f"Starting WebSocket server worker {settings.WORKER_ID}")
    logger.info(f"Shutdown timeout: {settings.SHUTDOWN_TIMEOUT_SECONDS}s")
    logger.info(f"Notification interval: {settings.NOTIFICATION_INTERVAL_SECONDS}s")
    logger.info("=" * 60)

    # Ensure state directory exists
    settings.ensure_state_dir()

    # Initialize state manager
    state_manager = StateManager(settings.WORKER_ID)

    # Set initial state (accepting connections)
    state_manager.set_accepting_connections(True)

    # Initialize connection manager
    connection_manager = ConnectionManager(settings.WORKER_ID, state_manager)

    # Initialize and start notification service
    notification_service = NotificationService(connection_manager)
    notification_service.start()

    logger.info(f"Worker {settings.WORKER_ID} startup complete")

    try:
        # Application runs here
        yield

    finally:
        # ===== SHUTDOWN =====
        logger.warning("=" * 60)
        logger.warning(f"Worker {settings.WORKER_ID} received shutdown signal")
        logger.warning("=" * 60)

        # Stop background services
        logger.info("Stopping background services...")
        await notification_service.stop()

        # Execute graceful shutdown
        shutdown_coordinator = ShutdownCoordinator(connection_manager)
        await shutdown_coordinator.execute()

        logger.info("=" * 60)
        logger.info(f"Worker {settings.WORKER_ID} shutdown complete")
        logger.info("=" * 60)


# Create FastAPI application with lifespan
app = FastAPI(
    title="WebSocket Server with Graceful Shutdown",
    description=(
        "Real-time WebSocket server with multi-worker support "
        "and graceful shutdown coordination"
    ),
    version="1.0.0",
    lifespan=lifespan
)


# Override dependency to provide connection manager instance
def get_manager_override():
    """Provide the global connection manager instance."""
    if connection_manager is None:
        raise RuntimeError("ConnectionManager not initialized")
    return connection_manager


app.dependency_overrides[get_connection_manager] = get_manager_override

# Include HTTP routes
app.include_router(router, tags=["HTTP"])


@app.websocket("/ws")
async def ws(websocket: WebSocket):
    """
    WebSocket endpoint for real-time bidirectional communication.

    Clients connect here to:
    - Receive periodic test notifications (every 10 seconds)
    - Send messages and receive echoes
    - Get notified about server shutdown

    Args:
        websocket: WebSocket connection
    """
    await websocket_endpoint(websocket, connection_manager)


# Root endpoint for basic info
@app.get("/", tags=["Info"])
async def root():
    """
    Root endpoint with basic server information.

    Returns:
        Server information and available endpoints
    """
    return {
        "service": "WebSocket Server with Graceful Shutdown",
        "worker_id": settings.WORKER_ID,
        "endpoints": {
            "websocket": "ws://localhost:8000/ws",
            "health": "http://localhost:8000/health",
            "broadcast": "http://localhost:8000/broadcast",
            "docs": "http://localhost:8000/docs"
        },
        "config": {
            "shutdown_timeout_seconds": settings.SHUTDOWN_TIMEOUT_SECONDS,
            "notification_interval_seconds": settings.NOTIFICATION_INTERVAL_SECONDS
        }
    }


if __name__ == "__main__":
    import uvicorn

    # For development - run with: python main.py
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=8000,
        reload=True,
        log_level="info"
    )
