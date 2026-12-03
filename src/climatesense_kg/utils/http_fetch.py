"""Bounded HTTP(S) fetching with public-address pinning on every hop."""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
from ipaddress import ip_address
import socket
from typing import Any, cast
from urllib.parse import urljoin, urlparse, urlunparse

import requests
from requests.adapters import HTTPAdapter

from .text_processing import sanitize_url

_REDIRECT_STATUS_CODES = {301, 302, 303, 307, 308}
_MAX_REDIRECTS = 5
_MAX_RESPONSE_BYTES = 5 * 1024 * 1024
_ALLOWED_TEXT_CONTENT_TYPES = {
    "text/html",
    "application/xhtml+xml",
    "text/plain",
}


class _UnsafeURLError(ValueError):
    """Raised when a URL could reach a non-public network address."""


class _ResponseTooLargeError(ValueError):
    """Raised when a response exceeds the bounded extraction size."""


class _UnsupportedContentError(ValueError):
    """Raised when a response cannot contain supported review text."""


class _DNSResolutionError(requests.ConnectionError):
    """Raised when a public hostname cannot be resolved."""


class _PinnedHTTPSAdapter(HTTPAdapter):
    """Verify TLS for the original host while connecting to a resolved IP."""

    def __init__(self, hostname: str) -> None:
        self._hostname = hostname
        super().__init__()

    def init_poolmanager(
        self,
        connections: int,
        maxsize: int,
        block: bool = False,
        **pool_kwargs: Any,
    ) -> None:
        pool_kwargs["assert_hostname"] = self._hostname
        pool_kwargs["server_hostname"] = self._hostname
        super().init_poolmanager(connections, maxsize, block, **pool_kwargs)


def _resolve_public_address(hostname: str, port: int) -> str:
    """Resolve a host once and return an address that is safe to connect to."""
    try:
        address_info = socket.getaddrinfo(
            hostname,
            port,
            family=socket.AF_UNSPEC,
            type=socket.SOCK_STREAM,
        )
    except socket.gaierror as exc:
        raise _DNSResolutionError(f"Unable to resolve host: {hostname}") from exc

    addresses: list[str] = []
    for (
        family,
        _socket_type,
        _protocol,
        _canonical_name,
        socket_address,
    ) in address_info:
        if family not in {socket.AF_INET, socket.AF_INET6}:
            continue
        address = socket_address[0]
        if not isinstance(address, str):
            continue
        if address not in addresses:
            addresses.append(address)

    if not addresses:
        raise _DNSResolutionError(f"No IP addresses found for host: {hostname}")

    for address in addresses:
        if not ip_address(address).is_global:
            raise _UnsafeURLError("URL resolves to a non-public network address")

    return addresses[0]


def _request_url_at_address(
    url: str,
    address: str,
    headers: dict[str, str],
    timeout: float,
) -> requests.Response:
    """Request a URL through its already validated address without re-resolving it."""
    parsed = urlparse(url)
    hostname = parsed.hostname
    if not hostname:
        raise _UnsafeURLError("Redirect URL has no hostname")

    default_port = 443 if parsed.scheme == "https" else 80
    port = parsed.port or default_port
    address_netloc = f"[{address}]" if ip_address(address).version == 6 else address

    pinned_url = urlunparse(parsed._replace(netloc=f"{address_netloc}:{port}"))

    host_header = f"[{hostname}]" if ":" in hostname else hostname
    if parsed.port is not None and parsed.port != default_port:
        host_header = f"{host_header}:{parsed.port}"

    session = requests.Session()
    session.trust_env = False
    if parsed.scheme == "https":
        session.mount("https://", _PinnedHTTPSAdapter(hostname))

    try:
        return session.get(
            pinned_url,
            headers={**headers, "Host": host_header},
            timeout=timeout,
            allow_redirects=False,
            stream=True,
        )
    finally:
        session.close()


def fetch_public_url(
    url: str,
    headers: dict[str, str] | None = None,
    timeout: float = 10,
    allowed_origin: str | None = None,
    *,
    header_provider: Callable[[str], dict[str, str]] | None = None,
) -> requests.Response:
    """Fetch a public HTTP(S) URL while validating and pinning every hop."""
    if (headers is None) == (header_provider is None):
        raise ValueError("Provide exactly one of headers or header_provider")

    current_url = url
    required_origin = _url_origin(allowed_origin) if allowed_origin else None
    if allowed_origin and required_origin is None:
        raise _UnsafeURLError("Configured origin must use HTTP or HTTPS")

    redirect_count = 0
    while True:
        parsed = urlparse(current_url)
        hostname = parsed.hostname
        if parsed.scheme not in {"http", "https"} or not hostname:
            raise _UnsafeURLError("Redirect URL must use HTTP or HTTPS")
        if parsed.username is not None or parsed.password is not None:
            raise _UnsafeURLError("URL credentials are not allowed")
        if required_origin is not None and _url_origin(current_url) != required_origin:
            raise _UnsafeURLError("URL is outside the configured origin")

        port = parsed.port or (443 if parsed.scheme == "https" else 80)
        address = _resolve_public_address(hostname, port)
        request_headers = (
            header_provider(current_url) if header_provider is not None else headers
        )
        response = _request_url_at_address(
            current_url,
            address,
            cast(dict[str, str], request_headers),
            timeout,
        )

        location = response.headers.get("Location")
        if response.status_code not in _REDIRECT_STATUS_CODES or not location:
            response.url = current_url
            return response

        response.close()
        redirect_count += 1
        if redirect_count > _MAX_REDIRECTS:
            raise requests.TooManyRedirects(
                f"Exceeded {_MAX_REDIRECTS} redirects",
                response=response,
            )

        redirected_url = sanitize_url(urljoin(current_url, location))
        if not redirected_url:
            raise _UnsafeURLError("Redirect target is not a valid HTTP(S) URL")
        current_url = redirected_url


def _url_origin(url: str) -> tuple[str, str, int] | None:
    """Return a canonical HTTP(S) origin tuple for exact comparisons."""
    parsed = urlparse(url)
    hostname = parsed.hostname
    scheme = parsed.scheme.lower()
    if scheme not in {"http", "https"} or not hostname:
        return None

    try:
        port = parsed.port
    except ValueError:
        return None

    default_port = 443 if scheme == "https" else 80
    return scheme, hostname.rstrip(".").lower(), port or default_port


def _read_bounded_text_response(
    response: requests.Response, max_bytes: int = _MAX_RESPONSE_BYTES
) -> str:
    """Read an allowed textual response without exceeding the byte limit."""
    content_type = response.headers.get("Content-Type", "").split(";", 1)[0].strip()
    if content_type.lower() not in _ALLOWED_TEXT_CONTENT_TYPES:
        raise _UnsupportedContentError(
            f"Unsupported response content type: {content_type or '<none>'}"
        )

    content_length = response.headers.get("Content-Length")
    if content_length:
        try:
            declared_length = int(content_length)
        except ValueError as exc:
            raise ValueError("Invalid response Content-Length") from exc
        if declared_length > max_bytes:
            raise _ResponseTooLargeError(
                f"Response exceeds the {max_bytes}-byte download limit"
            )

    chunks: list[bytes] = []
    bytes_read = 0
    for chunk in response.iter_content(chunk_size=64 * 1024):
        if not chunk:
            continue
        bytes_read += len(chunk)
        if bytes_read > max_bytes:
            raise _ResponseTooLargeError(
                f"Response exceeds the {max_bytes}-byte download limit"
            )
        chunks.append(chunk)

    encoding = response.encoding or "utf-8"
    return b"".join(chunks).decode(encoding, errors="replace")


def _parse_retry_after(value: object) -> datetime | None:
    """Parse an HTTP Retry-After value into an absolute UTC timestamp."""

    if not isinstance(value, str) or not value.strip():
        return None
    candidate = value.strip()
    now = datetime.now(UTC)
    if candidate.isdigit():
        return now + timedelta(seconds=int(candidate))
    try:
        parsed = parsedate_to_datetime(candidate)
    except (TypeError, ValueError, OverflowError):
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return max(now, parsed.astimezone(UTC))
