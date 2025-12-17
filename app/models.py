"""
Pydantic models for request/response validation and WebSocket messages.

This module defines all data models used throughout the application,
ensuring type safety and validation.
"""

from typing import Literal

from pydantic import BaseModel, Field


class BroadcastRequest(BaseModel):
    """
    Request model for broadcasting messages to WebSocket clients.

    Attributes:
        message: The message content to broadcast to all connected clients
    """

    message: str = Field(
        ...,
        min_length=1,
        max_length=1000,
        description="Message to broadcast to all connected WebSocket clients",
    )


class BroadcastResponse(BaseModel):
    """
    Response model for broadcast endpoint.

    Attributes:
        status: Operation status (always "ok" for successful broadcasts)
        delivered: Number of clients that received the message
        worker_id: ID of the worker that processed the broadcast
    """

    status: Literal["ok"] = "ok"
    delivered: int = Field(
        ..., ge=0, description="Number of clients that received the message"
    )
    worker_id: str = Field(..., description="Worker process ID")


class HealthResponse(BaseModel):
    """
    Response model for health check endpoint.

    Attributes:
        status: Service health status
        worker_id: ID of the worker responding to the health check
        accepting_ws: Whether the server is currently accepting new WebSocket connections
        local_connections: Number of WebSocket connections on this worker
        total_connections: Total number of WebSocket connections across all workers
    """

    status: Literal["ok"] = "ok"
    worker_id: str = Field(..., description="Worker process ID")
    accepting_ws: bool = Field(
        ..., description="Whether server accepts new connections"
    )
    local_connections: int = Field(
        ..., ge=0, description="Connections on this worker"
    )
    total_connections: int = Field(
        ..., ge=0, description="Total connections across all workers"
    )


class WebSocketMessage(BaseModel):
    """
    Base model for WebSocket messages sent to clients.

    Attributes:
        type: Message type identifier
        ts: Unix timestamp when the message was created
    """

    type: str = Field(..., description="Message type identifier")
    ts: float = Field(..., description="Unix timestamp")


class TestNotification(WebSocketMessage):
    """
    Periodic test notification sent to all connected clients.

    Attributes:
        type: Always "test_notification"
        ts: Timestamp when notification was sent
    """

    type: Literal["test_notification"] = "test_notification"


class ShutdownNotification(WebSocketMessage):
    """
    Notification sent when server initiates graceful shutdown.

    Attributes:
        type: Always "shutdown"
        ts: Timestamp when shutdown was initiated
    """

    type: Literal["shutdown"] = "shutdown"


class BroadcastMessage(WebSocketMessage):
    """
    User-initiated broadcast message.

    Attributes:
        type: Always "broadcast"
        message: The broadcast message content
        worker_id: ID of worker that sent the broadcast
        ts: Timestamp when message was sent
    """

    type: Literal["broadcast"] = "broadcast"
    message: str = Field(..., description="Broadcast message content")
    worker_id: str = Field(..., description="Worker that sent the broadcast")


class EchoMessage(WebSocketMessage):
    """
    Echo response for client messages.

    Attributes:
        type: Always "echo"
        message: The echoed message content
        worker_id: ID of worker that sent the echo
        ts: Timestamp when echo was sent
    """

    type: Literal["echo"] = "echo"
    message: str = Field(..., description="Echoed message content")
    worker_id: str = Field(..., description="Worker that sent the echo")
