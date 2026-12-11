"""URL validation and normalization (ARCHITECTURE.md §7.1).

Two spellings of the same resource must normalize to the same string, because
``sha256(normalized_url)`` is the deduplication key in PostgreSQL.
"""

import hashlib
import re
from urllib.parse import urljoin, urlsplit, urlunsplit, unquote

MAX_URL_LENGTH = 2048
DEFAULT_PORTS = {"http": 80, "https": 443}
TRACKING_PARAMS = {"gclid", "fbclid", "msclkid", "yclid", "dclid", "_ga", "_gl", "igshid"}
TRACKING_PREFIXES = ("utm_", "mc_")

_UNRESERVED = set("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-._~")
# Characters allowed to appear literally in a path or query (RFC 3986 pchar + "/" + "?").
_ALLOWED = _UNRESERVED | set("!$&'()*+,;=:@/?%")
_PCT = re.compile(r"%([0-9A-Fa-f]{2})")


class InvalidURL(ValueError):
    pass


def _normalize_percent(component: str) -> str:
    """Decode escapes of unreserved characters, upper-case the rest, escape the illegal."""

    def fix(match: re.Match) -> str:
        char = chr(int(match.group(1), 16))
        return char if char in _UNRESERVED else "%" + match.group(1).upper()

    component = _PCT.sub(fix, component)
    out = []
    for i, ch in enumerate(component):
        if ch == "%" and not _PCT.match(component, i):
            out.append("%25")
        elif ch in _ALLOWED:
            out.append(ch)
        else:
            out.extend(f"%{b:02X}" for b in ch.encode("utf-8"))
    return "".join(out)


def _remove_dot_segments(path: str) -> str:
    """RFC 3986 §5.2.4."""
    output: list[str] = []
    for segment in path.split("/"):
        if segment == "..":
            if len(output) > 1:
                output.pop()
        elif segment != ".":
            output.append(segment)
    result = "/".join(output)
    if path.endswith(("/.", "/..")):
        result += "/"
    if not result.startswith("/"):
        result = "/" + result
    return result


def _normalize_host(hostname: str) -> str:
    host = hostname.rstrip(".").lower()
    if not host:
        raise InvalidURL("missing host")
    if host.startswith("[") or ":" in host:  # IPv6 literal
        return f"[{host.strip('[]')}]"
    try:
        host = host.encode("idna").decode("ascii")
    except UnicodeError as exc:
        raise InvalidURL(f"invalid host: {hostname}") from exc
    if not re.fullmatch(r"[a-z0-9.-]+", host) or ".." in host:
        raise InvalidURL(f"invalid host: {hostname}")
    return host


def _normalize_query(query: str) -> str:
    kept = []
    for pair in query.split("&"):
        if not pair:
            continue
        key = unquote(pair.split("=", 1)[0]).lower()
        if key in TRACKING_PARAMS or key.startswith(TRACKING_PREFIXES):
            continue
        kept.append(_normalize_percent(pair))
    return "&".join(sorted(kept))


def normalize_url(raw: str, base: str | None = None) -> str:
    """Return the canonical form of ``raw`` (resolved against ``base``) or raise InvalidURL."""
    if not isinstance(raw, str):
        raise InvalidURL("url must be a string")
    raw = raw.strip()
    if not raw:
        raise InvalidURL("empty url")
    if base:
        raw = urljoin(base, raw)
    if len(raw) > MAX_URL_LENGTH:
        raise InvalidURL("url too long")
    try:
        parts = urlsplit(raw)
        port = parts.port
    except ValueError as exc:
        raise InvalidURL(str(exc)) from exc

    scheme = parts.scheme.lower()
    if scheme not in DEFAULT_PORTS:
        raise InvalidURL(f"unsupported scheme: {scheme or '(none)'}")
    if not parts.hostname:
        raise InvalidURL("missing host")

    host = _normalize_host(parts.hostname)
    netloc = host if port in (None, DEFAULT_PORTS[scheme]) else f"{host}:{port}"
    path = _remove_dot_segments(_normalize_percent(parts.path or "/"))
    query = _normalize_query(parts.query)

    url = urlunsplit((scheme, netloc, path, query, ""))
    if len(url) > MAX_URL_LENGTH:
        raise InvalidURL("url too long")
    return url


def url_hash(normalized_url: str) -> str:
    return hashlib.sha256(normalized_url.encode("utf-8")).hexdigest()


def domain_of(normalized_url: str) -> str:
    """Host name without port; the unit for politeness (robots, rate limits)."""
    return urlsplit(normalized_url).hostname or ""


def is_valid(raw: str) -> bool:
    try:
        normalize_url(raw)
        return True
    except InvalidURL:
        return False
