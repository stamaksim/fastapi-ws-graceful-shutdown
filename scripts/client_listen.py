import argparse
import asyncio
import json
import signal
from functools import partial
from typing import Any, Optional
import websockets
from websockets.legacy.client import WebSocketClientProtocol


def _pretty_print(prefix: str, payload: str) -> None:
    """
    Try to pretty-print JSON payloads, fall back to raw text otherwise.
    """
    try:
        parsed = json.loads(payload)
        formatted = json.dumps(parsed, indent=2, ensure_ascii=False)
        print(f"{prefix}\n{formatted}\n")
    except json.JSONDecodeError:
        print(f"{prefix} {payload}")


async def _reader(ws: WebSocketClientProtocol) -> None:
    """
    Continuously read incoming messages from the WebSocket.
    """
    async for message in ws:
        _pretty_print("<<", message)


async def _writer(
    ws: WebSocketClientProtocol,
    initial_message: Optional[str],
) -> None:
    """
    Prompt the user for messages and send them to the server.

    Supports special commands:
        /quit or /q  – close the connection
        /ping        – send a WebSocket ping frame
    """
    loop = asyncio.get_running_loop()

    if initial_message:
        await ws.send(initial_message)
        print(f">> {initial_message}")

    while True:
        text = await loop.run_in_executor(None, partial(input, ">> "))
        text = text.strip()

        if text in {"/quit", "/q"}:
            print("closing connection...")
            await ws.close(code=1000, reason="client requested shutdown")
            break

        if text == "/ping":
            await ws.ping()
            print(">> (ping)")
            continue

        if text:
            await ws.send(text)
            print(f">> {text}")


async def _auto_ping(ws: WebSocketClientProtocol, interval: float) -> None:
    """
    Periodically send WebSocket ping frames to keep the connection alive.
    """
    try:
        while True:
            await asyncio.sleep(interval)
            await ws.ping()
            print(">> (auto ping)")
    except asyncio.CancelledError:
        # Task cancelled when connection is closing
        return


async def main(
    uri: str,
    initial_message: Optional[str],
    ping_interval: Optional[float],
    timeout: Optional[float],
) -> None:
    """
    Connect to the WebSocket server and start reader/writer tasks.
    """
    print(f"connecting to {uri} ...")

    try:
        async with websockets.connect(uri, ping_timeout=timeout) as ws:
            print(
                "connected. type messages to send, /ping, or /quit to exit.\n"
            )

            tasks: list[asyncio.Task[Any]] = [
                asyncio.create_task(_reader(ws)),
                asyncio.create_task(_writer(ws, initial_message)),
            ]

            if ping_interval:
                tasks.append(
                    asyncio.create_task(_auto_ping(ws, ping_interval))
                )

            done, pending = await asyncio.wait(
                tasks, return_when=asyncio.FIRST_COMPLETED
            )

            # Cancel all remaining tasks
            for task in pending:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task

            # Propagate exceptions, if any
            for task in done:
                task.result()

    except websockets.exceptions.ConnectionClosed as e:
        print(f"connection closed by server: code={e.code}, reason={e.reason}")
    except Exception as exc:
        print(f"connection error: {exc}")


def _setup_signal_handlers(stop_event: asyncio.Event) -> None:
    """
    Allow Ctrl+C to stop the asyncio event loop gracefully.
    """
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop_event.set)


if __name__ == "__main__":
    import contextlib

    parser = argparse.ArgumentParser(
        description="Simple WebSocket console client."
    )
    parser.add_argument(
        "--uri",
        default="ws://127.0.0.1:8000/ws",
        help="WebSocket endpoint to connect to (default: %(default)s)",
    )
    parser.add_argument(
        "--message",
        help="Send this message immediately after connecting.",
    )
    parser.add_argument(
        "--ping-interval",
        type=float,
        help="Send automatic ping frames every N seconds.",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        help="Fail connection if no pong is received within N seconds.",
    )

    args = parser.parse_args()

    async def runner() -> None:
        await main(
            uri=args.uri,
            initial_message=args.message,
            ping_interval=args.ping_interval,
            timeout=args.timeout,
        )

    try:
        asyncio.run(runner())
    except KeyboardInterrupt:
        print("\ninterrupted by user")
    except websockets.exceptions.ConnectionClosed as e:
        print(f"connection closed: code={e.code}, reason={e.reason}")
