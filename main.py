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
from app.core.shutdown import ShutdownCoordinator
from app.core.state_manager import StateManager
from app.services.notification import NotificationService
from app.services.worker_heartbeat import WorkerHeartbeatService
from app.api.routes import router, get_connection_manager
from app.api.websocket import websocket_endpoint

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(process)d] %(levelname)s %(name)s - %(message)s",
)
logger = logging.getLogger(__name__)

# Global instances (initialized in lifespan)
connection_manager: ConnectionManager | None = None
notification_service: NotificationService | None = None
heartbeat_service: WorkerHeartbeatService | None = None


def get_manager_override() -> ConnectionManager:
    """Provide the global connection manager instance."""
    if connection_manager is None:
        raise RuntimeError("ConnectionManager not initialized")
    return connection_manager


@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    Application lifespan manager.

    Startup:
      - Ensure shared state directory exists
      - Initialize StateManager and reset startup state (if available)
      - Create ConnectionManager
      - Start WorkerHeartbeatService
      - Start NotificationService

    Shutdown:
      - Immediately stop accepting new WebSocket connections
      - Stop background services (notification + heartbeat)
      - Execute coordinated graceful shutdown (wait for WS drain or timeout)
    """
    global connection_manager, notification_service, heartbeat_service

    # ===== STARTUP =====
    logger.info("=" * 60)
    logger.info(f"Starting WebSocket server worker {settings.WORKER_ID}")
    logger.info(f"Shutdown timeout: {settings.SHUTDOWN_TIMEOUT_SECONDS}s")
    logger.info(
        f"Notification interval: {settings.NOTIFICATION_INTERVAL_SECONDS}s"
    )
    logger.info("=" * 60)

    settings.ensure_state_dir()

    state_manager = StateManager(settings.WORKER_ID)

    # Reset state from previous runs if method exists; otherwise do minimal init.
    # (This prevents inheriting stale shutdown_start/accepting state.)
    try:
        state_manager.reset_startup_state()  # if you implemented it
    except AttributeError:
        state_manager.set_accepting_connections(True)
        # Initialize own count file to 0 to avoid confusing totals after crashes
        state_manager.update_worker_connection_count(0)

    connection_manager = ConnectionManager(settings.WORKER_ID, state_manager)

    # Start heartbeat first so other workers can safely rely on totals.
    heartbeat_service = WorkerHeartbeatService(connection_manager)
    heartbeat_service.start()

    notification_service = NotificationService(connection_manager)
    notification_service.start()

    logger.info(f"Worker {settings.WORKER_ID} startup complete")

    try:
        yield
    finally:
        # ===== SHUTDOWN =====
        logger.warning("=" * 60)
        logger.warning(f"Worker {settings.WORKER_ID} received shutdown signal")
        logger.warning("=" * 60)

        # 1) Immediately stop accepting NEW WebSocket connections
        # This reduces the window where new clients could still connect during shutdown.
        if connection_manager is not None:
            try:
                connection_manager.state_manager.set_accepting_connections(
                    False
                )
                logger.info(
                    "Server stopped accepting new WebSocket connections"
                )
            except Exception as e:
                logger.exception(
                    f"Failed to set accepting=false during shutdown: {e}"
                )

        # 2) Stop background services
        if notification_service is not None:
            try:
                logger.info("Stopping NotificationService...")
                await notification_service.stop()
            except Exception as e:
                logger.exception(f"Error stopping NotificationService: {e}")

        if heartbeat_service is not None:
            try:
                logger.info("Stopping WorkerHeartbeatService...")
                await heartbeat_service.stop()
            except Exception as e:
                logger.exception(f"Error stopping WorkerHeartbeatService: {e}")

        # 3) Execute coordinated graceful shutdown (drain WS or timeout)
        if connection_manager is not None:
            try:
                shutdown_coordinator = ShutdownCoordinator(connection_manager)
                await shutdown_coordinator.execute()
            except Exception as e:
                logger.exception(f"ShutdownCoordinator failed: {e}")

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
    lifespan=lifespan,
)

# Dependency override to provide the actual ConnectionManager instance
app.dependency_overrides[get_connection_manager] = get_manager_override

# Include HTTP routes
app.include_router(router, tags=["HTTP"])


@app.websocket("/ws")
async def ws(websocket: WebSocket):
    """
    WebSocket endpoint for real-time bidirectional communication.
    """
    manager = get_manager_override()
    await websocket_endpoint(websocket, manager)


@app.get("/", tags=["Info"])
async def root():
    """
    Root endpoint with basic server information.
    """
    return {
        "service": "WebSocket Server with Graceful Shutdown",
        "worker_id": settings.WORKER_ID,
        "endpoints": {
            "websocket": "ws://localhost:8000/ws",
            "health": "http://localhost:8000/health",
            "broadcast": "http://localhost:8000/broadcast",
            "docs": "http://localhost:8000/docs",
        },
        "config": {
            "shutdown_timeout_seconds": settings.SHUTDOWN_TIMEOUT_SECONDS,
            "notification_interval_seconds": settings.NOTIFICATION_INTERVAL_SECONDS,
            "worker_heartbeat_seconds": getattr(
                settings, "WORKER_HEARTBEAT_SECONDS", None
            ),
        },
    }


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=8000,
        reload=True,
        log_level="info",
    )
