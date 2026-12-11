"""Minimal HTTP health endpoint for the non-HTTP services (scheduler, worker).

Kubernetes probes hit ``GET /healthz``; the service reports healthy while its
main loop keeps calling ``Health.beat()``.
"""

import asyncio
import json
import time


class Health:
    def __init__(self, stale_after_s: float = 60.0):
        self.stale_after_s = stale_after_s
        self.last_beat = time.monotonic()
        self.details: dict = {}

    def beat(self, **details) -> None:
        self.last_beat = time.monotonic()
        self.details.update(details)

    @property
    def healthy(self) -> bool:
        return time.monotonic() - self.last_beat < self.stale_after_s

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            request_line = await asyncio.wait_for(reader.readline(), timeout=5)
            # Drain headers.
            while (line := await asyncio.wait_for(reader.readline(), timeout=5)) not in (b"\r\n", b"\n", b""):
                pass
            path = request_line.split()[1].decode() if len(request_line.split()) > 1 else "/"
            if path.startswith("/healthz"):
                ok = self.healthy
                body = json.dumps({"status": "ok" if ok else "stale", **self.details}).encode()
                status = "200 OK" if ok else "503 Service Unavailable"
            else:
                body, status = b'{"status":"not found"}', "404 Not Found"
            writer.write(
                f"HTTP/1.1 {status}\r\nContent-Type: application/json\r\n"
                f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n".encode() + body
            )
            await writer.drain()
        except (asyncio.TimeoutError, ConnectionError, IndexError):
            pass
        finally:
            writer.close()

    async def serve(self, port: int) -> asyncio.Server:
        return await asyncio.start_server(self._handle, "0.0.0.0", port)
