# FastAPI WebSocket Server with Graceful Shutdown

A **FastAPI WebSocket server** that supports real-time notifications to connected clients and implements a **graceful shutdown mechanism** suitable for both single-worker and multi-worker (`uvicorn --workers > 1`) deployments.

## Overview

This service is designed to safely handle long-lived WebSocket connections while ensuring predictable and controlled shutdown behavior.

On shutdown (`SIGINT` / `SIGTERM`):

- The server **stops accepting new WebSocket connections**
- It **waits for all active connections** across all workers to close
- A **shutdown timeout** (default: 30 minutes) is enforced
- Remaining connections are **force-closed** if the timeout is reached

Multi-worker coordination is achieved via a **filesystem-based shared state**, allowing workers to share shutdown state and connection counts without external dependencies.

---

## Features

### WebSocket Support
- Endpoint: `GET /ws`
- Real-time bidirectional communication
- Echo responses for client messages

### Connection Management
- Tracks active connections per worker
- Removes clients on disconnect
- Broadcast support to all clients connected to the **same worker**

### Periodic Notifications
- Sends a test notification to connected clients every _N_ seconds
- Interval configurable via environment variables

### Graceful Shutdown
- Stops accepting new WebSocket connections
- Waits for all connections across workers to close
- Enforces a configurable shutdown deadline
- Logs shutdown progress:
  - `local_connections`
  - `total_connections`
  - remaining time

### Multi-Worker Support
- Works with `uvicorn --workers > 1`
- Uses a shared filesystem directory to coordinate:
  - Accepting state
  - Shutdown start timestamp
  - Per-worker connection counts
- Includes a heartbeat service to keep worker state fresh

---

## Project Structure

```text
.
├── main.py
└── app
    ├── api
    │   ├── routes.py          # HTTP endpoints (/health, /broadcast)
    │   └── websocket.py       # WebSocket handler implementation
    ├── core
    │   ├── connection_manager.py
    │   ├── shutdown.py        # ShutdownCoordinator
    │   └── state_manager.py   # File-based shared state
    ├── services
    │   ├── notification.py    # Periodic notifications
    │   └── worker_heartbeat.py
    ├── config.py
    └── models.py
└── scripts
    ├── client_listen.py
    └── load_test.py
```
___

## Requirements

- **Python 3.10+** (3.11+ recommended)
- **uv** for dependency management (recommended)
- **Linux / macOS / Windows** supported  
  _(the shared state directory must be writable)_

---

## Setup
### 1. Install Dependencies
From the project root:  

```bash
  uv sync
```

If uv is not installed, install it first and restart your shell.  
### 2. Verify Environment
```bash
  uv run python -c "import fastapi, uvicorn; print('OK')"
```
Running the Server  
Single Worker (Development)
```bash
  uv run uvicorn main:app --reload
```
Multi-Worker (Production-like)
```bash
  uv run uvicorn main:app --workers 4
```
Endpoints  
WebSocket  
ws://127.0.0.1:8000/ws  
Health Check  
```bash
  GET http://127.0.0.1:8000/health
```
Returns:
* current worker ID 
* whether the server is accepting WebSocket connections 
* local connection count (this worker)
* total connection count across all workers

Broadcast (HTTP)  
```bash
  POST http://127.0.0.1:8000/broadcast
```

Example:  
curl -X POST http://127.0.0.1:8000/broadcast \
  -H "Content-Type: application/json" \
  -d '{"message":"hello from http"}'

**Note:
This broadcasts only to clients connected to the same worker that receives the HTTP request.
A true multi-worker broadcast requires a shared pub/sub system (e.g. Redis).**
Testing the WebSocket Endpoint  
Option A: Console Client (Recommended)  
Start the server first, then in another terminal:
```bash
  uv run python scripts/client_listen.py --uri ws://127.0.0.1:8000/ws
```
Behavior:
* Receives periodic test_notification messages 
* Echoes any message you type 
* Use /quit to close the connection   

Option B: Load Test Script
```bash
  uv run python scripts/load_test.py --clients 10 --duration 60 --interval 2
```
This creates multiple concurrent clients that:
* send messages 
* validate server responses 
* maintain connections for the specified duration 

Graceful Shutdown Logic  
When the process receives SIGINT (Ctrl+C) or SIGTERM, the following sequence is executed:  
1. Stop Accepting New Connections
* A shared accepting flag is flipped 
* All workers reject new /ws connections 
* New clients receive WebSocket close code 1012 (“service restart / server shutdown”)  

2. Notify Connected Clients 
* Each worker broadcasts a shutdown notification to its local clients

3. Drain Existing Connections  
Workers periodically check:
* local_connections: connections on the current worker
* total_connections: sum across all workers (shared state)

Shutdown completes when:  
total_connections == 0

4. Force Shutdown After Timeout
* If the shutdown deadline is reached (default: 30 minutes)
* Remaining local connections are force-closed 
* Worker proceeds to exit

5. Cleanup
* Each worker removes its state files from the shared directory
This approach prevents abrupt termination while ensuring the service does not hang indefinitely.

Multi-Worker Coordination

With uvicorn --workers N, each worker is a separate process with isolated memory.
Global coordination is achieved via a shared filesystem directory containing:

* accepting file  
Indicates whether new WebSocket connections are allowed  
* shutdown_start file  
Stores the first shutdown timestamp (atomic “first writer wins”)
* worker_<id>_count files  
Per-worker active connection counts

A worker heartbeat service periodically refreshes its count file to prevent stale state during long-lived connections.  
Configuration  

All configuration is handled via environment variables:

| Variable | Default | Description |
|--------|--------|------------|
| `SHUTDOWN_TIMEOUT_SECONDS` | `1800` | Max wait time for graceful shutdown (30 minutes) |
| `STATE_DIR` | `/tmp/ws_server_state` | Shared directory for multi-worker coordination |
| `NOTIFICATION_INTERVAL_SECONDS` | `10` | Interval between periodic test notifications |
| `SHUTDOWN_CHECK_INTERVAL_SECONDS` | `5` | How often workers re-check shutdown progress |
| `WORKER_HEARTBEAT_SECONDS` | `2` | Heartbeat interval to refresh worker count file |
| `STALE_WORKER_THRESHOLD_SECONDS` | `10` | Threshold for considering worker state outdated |

Example

STATE_DIR=/tmp/ws_state \
SHUTDOWN_TIMEOUT_SECONDS=60 \
NOTIFICATION_INTERVAL_SECONDS=5 \
uv run uvicorn main:app --workers 4

Notes / Limitations
* POST /broadcast broadcasts only within the receiving worker
* Cross-worker broadcasting requires Redis Pub/Sub or another message broker
* Filesystem-based coordination is intended for single-host, multi-process deployments

