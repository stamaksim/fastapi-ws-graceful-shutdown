import argparse
import asyncio
import json
import os
import time
from dataclasses import dataclass
from typing import Optional

import websockets


@dataclass(slots=True)
class ClientStats:
    messages_sent: int = 0
    messages_received: int = 0
    first_error: Optional[str] = None
    duration: float = 0.0


async def load_test_client(
    client_id: int,
    uri: str,
    duration: float,
    interval: float,
    payload_size: int,
) -> ClientStats:
    """
    Single client task that connects to the server, sends messages,
    and listens for responses during the given duration.
    """
    stats = ClientStats()
    start = time.perf_counter()

    message_template = {
        "type": "load_test",
        "client_id": client_id,
        "pid": os.getpid(),
        "payload": "x" * payload_size,
        "ts": None,
    }

    try:
        async with websockets.connect(uri) as ws:
            while time.perf_counter() - start < duration:
                message_template["ts"] = time.time()
                await ws.send(json.dumps(message_template))
                stats.messages_sent += 1

                try:
                    response = await asyncio.wait_for(
                        ws.recv(), timeout=duration
                    )
                    if response:
                        stats.messages_received += 1
                except asyncio.TimeoutError:
                    stats.first_error = "response timeout"
                    break

                await asyncio.sleep(interval)

    except Exception as exc:
        stats.first_error = str(exc)
    finally:
        stats.duration = time.perf_counter() - start

    return stats


async def run_load_test(
    clients: int,
    uri: str,
    duration: float,
    interval: float,
    payload_size: int,
) -> None:
    """
    Launch multiple concurrent client tasks and print aggregated statistics.
    """
    tasks = [
        asyncio.create_task(
            load_test_client(
                client_id=i + 1,
                uri=uri,
                duration=duration,
                interval=interval,
                payload_size=payload_size,
            )
        )
        for i in range(clients)
    ]

    stats_list = await asyncio.gather(*tasks)

    total_sent = sum(s.messages_sent for s in stats_list)
    total_received = sum(s.messages_received for s in stats_list)
    errors = [s.first_error for s in stats_list if s.first_error]
    avg_duration = sum(s.duration for s in stats_list) / max(
        len(stats_list), 1
    )

    print("=" * 60)
    print("Load test summary")
    print("=" * 60)
    print(f"Clients:               {clients}")
    print(f"Target URI:            {uri}")
    print(f"Test duration:         {duration:.1f}s (per client)")
    print(f"Send interval:         {interval:.3f}s")
    print(f"Payload size:          {payload_size} bytes")
    print("-" * 60)
    print(f"Total messages sent:   {total_sent}")
    print(f"Total messages recv:   {total_received}")
    print(f"Average client uptime: {avg_duration:.2f}s")
    print(f"Errors:                {len(errors)}")
    if errors:
        print("Sample error:", errors[0])
    print("=" * 60)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Simple WebSocket load tester for the FastAPI server."
    )
    parser.add_argument(
        "--uri",
        default="ws://127.0.0.1:8000/ws",
        help="WebSocket endpoint to test (default: %(default)s)",
    )
    parser.add_argument(
        "--clients",
        type=int,
        default=50,
        help="Number of concurrent WebSocket clients (default: %(default)s)",
    )
    parser.add_argument(
        "--duration",
        type=float,
        default=30.0,
        help="Duration of the test per client in seconds (default: %(default)s)",
    )
    parser.add_argument(
        "--interval",
        type=float,
        default=1.0,
        help="Seconds between messages for each client (default: %(default)s)",
    )
    parser.add_argument(
        "--payload-size",
        type=int,
        default=64,
        help="Size of the string payload appended to each message (default: %(default)s)",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    asyncio.run(
        run_load_test(
            clients=args.clients,
            uri=args.uri,
            duration=args.duration,
            interval=args.interval,
            payload_size=args.payload_size,
        )
    )
