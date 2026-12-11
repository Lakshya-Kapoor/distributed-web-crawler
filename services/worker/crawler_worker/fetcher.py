"""HTTP fetching with an SSRF guard, manual redirect handling and a body-size cap."""

import asyncio
import ipaddress
import socket
import time
from dataclasses import dataclass
from urllib.parse import urlsplit

import httpx

from crawler_common.urls import InvalidURL, normalize_url


class FetchError(Exception):
    def __init__(self, kind: str, message: str, retryable: bool):
        super().__init__(f"{kind}: {message}")
        self.kind = kind
        self.retryable = retryable


@dataclass
class FetchResult:
    final_url: str
    status: int
    content_type: str
    body: bytes
    elapsed_ms: int
    truncated: bool

    @property
    def is_html(self) -> bool:
        return "html" in self.content_type or (not self.content_type and self.body.lstrip()[:1] == b"<")

    def text(self) -> str:
        charset = "utf-8"
        for part in self.content_type.split(";"):
            if part.strip().lower().startswith("charset="):
                charset = part.split("=", 1)[1].strip().strip('"') or charset
        try:
            return self.body.decode(charset, errors="replace")
        except LookupError:
            return self.body.decode("utf-8", errors="replace")


def _is_public(ip: ipaddress._BaseAddress) -> bool:
    return not (ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_multicast
                or ip.is_reserved or ip.is_unspecified)


async def guard(url: str, allowlist: set[str]) -> None:
    """Refuse URLs whose host resolves to internal addresses (unless allow-listed)."""
    parts = urlsplit(url)
    host = (parts.hostname or "").lower()
    if host in allowlist:
        return
    port = parts.port or (443 if parts.scheme == "https" else 80)
    try:
        infos = await asyncio.get_running_loop().getaddrinfo(host, port, type=socket.SOCK_STREAM)
    except socket.gaierror as exc:
        transient = exc.errno in (socket.EAI_AGAIN,)
        raise FetchError("dns_error", f"{host}: {exc.strerror}", retryable=transient) from exc
    for info in infos:
        ip = ipaddress.ip_address(info[4][0])
        if not _is_public(ip):
            raise FetchError("blocked_address", f"{host} resolves to non-public address {ip}", retryable=False)


class Fetcher:
    def __init__(self, *, user_agent: str, timeout_s: float, max_bytes: int, max_redirects: int, allowlist: set[str]):
        self.timeout_s = timeout_s
        self.max_bytes = max_bytes
        self.max_redirects = max_redirects
        self.allowlist = allowlist
        self.client = httpx.AsyncClient(
            timeout=httpx.Timeout(timeout_s),
            follow_redirects=False,
            headers={"User-Agent": user_agent, "Accept": "text/html,application/xhtml+xml;q=0.9,*/*;q=0.5"},
            limits=httpx.Limits(max_connections=100, max_keepalive_connections=20),
        )

    async def close(self) -> None:
        await self.client.aclose()

    async def fetch(self, url: str) -> FetchResult:
        start = time.perf_counter()
        try:
            async with asyncio.timeout(self.timeout_s * 2):
                return await self._fetch(url, start)
        except TimeoutError as exc:
            raise FetchError("timeout", f"no complete response within {self.timeout_s * 2:.0f}s", retryable=True) from exc

    async def _fetch(self, url: str, start: float) -> FetchResult:
        for _hop in range(self.max_redirects + 1):
            await guard(url, self.allowlist)
            try:
                async with self.client.stream("GET", url) as resp:
                    if resp.is_redirect and resp.headers.get("location"):
                        try:
                            url = normalize_url(resp.headers["location"], base=url)
                        except InvalidURL as exc:
                            raise FetchError("bad_redirect", str(exc), retryable=False) from exc
                        continue
                    body, truncated = bytearray(), False
                    async for chunk in resp.aiter_bytes():
                        body.extend(chunk)
                        if len(body) > self.max_bytes:
                            del body[self.max_bytes:]
                            truncated = True
                            break
                    return FetchResult(
                        final_url=url, status=resp.status_code,
                        content_type=resp.headers.get("content-type", "").lower(),
                        body=bytes(body), elapsed_ms=round((time.perf_counter() - start) * 1000),
                        truncated=truncated,
                    )
            except httpx.TimeoutException as exc:
                raise FetchError("timeout", f"{type(exc).__name__} after {self.timeout_s:.0f}s", retryable=True) from exc
            except (httpx.TransportError, httpx.DecodingError) as exc:
                raise FetchError("network_error", f"{type(exc).__name__}: {exc}", retryable=True) from exc
        raise FetchError("too_many_redirects", f"more than {self.max_redirects} redirects", retryable=False)
