"""Text canonicalization and URL normalization utilities."""

from __future__ import annotations

from collections.abc import Iterable
import html
import logging
import re
from urllib.parse import quote, urlparse, urlunparse

logger = logging.getLogger(__name__)

_URL_PATTERN = re.compile(r"https?://\S+", flags=re.IGNORECASE)
_SURROGATE_PATTERN = re.compile(r"[\ud800-\udfff]")
_INVALID_PERCENT_ESCAPE = re.compile(r"%(?![0-9A-Fa-f]{2})")


def canonicalize_text(text: str) -> str:
    """Canonicalize text without discarding identity-bearing content.

    Args:
        text: Raw text to normalize

    Returns:
        str: Canonicalized text
    """
    # JSON may contain escaped, unpaired UTF-16 surrogates. Convert any valid
    # surrogate pair to its Unicode code point and replace lone surrogates.
    if _SURROGATE_PATTERN.search(text):
        text = text.encode("utf-16", errors="surrogatepass").decode(
            "utf-16", errors="replace"
        )

    # Normalize HTML entities and whitespace while preserving URLs and other
    # content that can distinguish one claim from another.
    text = text.replace("&amp;", "&")
    text = text.replace("\xa0", " ")  # Normalize non-breaking spaces
    text = html.unescape(text)  # Unescape HTML entities
    text = " ".join(text.split())  # Normalize whitespace

    return text


def normalize_analysis_text(text: str) -> str:
    """Normalize text for NLP analysis, where URLs carry little meaning."""

    text = canonicalize_text(text)
    text = _URL_PATTERN.sub("", text)
    return " ".join(text.split())


def validate_claim_text(text: str) -> str:
    """Return canonical claim text or raise when it is not meaningful."""

    canonical_text = canonicalize_text(text)
    if not canonical_text:
        raise ValueError("claim text is empty after canonicalization")
    if _URL_PATTERN.fullmatch(canonical_text):
        raise ValueError("claim text contains only a URL")
    if not any(character.isalnum() for character in canonical_text):
        raise ValueError("claim text does not contain meaningful content")

    return canonical_text


def normalize_organization_url(url: str | None) -> str | None:
    """Normalize a URL to its canonical root form for organization deduplication.

    Reduces any URL variant to a single canonical form so that different
    representations of the same website map to one organization:
      - Strips path, query, and fragment (keeps only scheme + authority)
      - Normalizes scheme to https
      - Lowercases the hostname and removes a leading ``www.``
      - Removes default ports (80, 443)
      - Strips trailing slashes

    Examples:
        http://www.stopfake.org           → https://stopfake.org
        https://www.stopfake.org/         → https://stopfake.org
        https://www.stopfake.org/en/about → https://stopfake.org
    """
    if not url:
        return None

    candidate = url.strip()
    if not candidate:
        return None

    has_scheme = bool(re.match(r"^[a-zA-Z][a-zA-Z0-9+.-]*://", candidate))
    to_parse = candidate if has_scheme else f"https://{candidate}"

    try:
        parsed = urlparse(to_parse)
    except Exception:
        return None

    if parsed.scheme not in ("http", "https"):
        return None

    hostname = parsed.hostname
    if not hostname:
        return None
    if any(ch.isspace() or ch in '"<>' for ch in hostname):
        return None

    try:
        hostname = hostname.encode("idna").decode("ascii")
    except UnicodeError:
        return None

    port = None
    try:
        port = parsed.port
    except ValueError:
        return None

    if hostname.startswith("www."):
        hostname = hostname[4:]

    netloc = hostname
    if port and port not in (80, 443):
        netloc = f"{hostname}:{port}"

    return f"https://{netloc}"


def sanitize_url(url: str) -> str | None:
    """Sanitize a URL and ensure it is safe for RDF serialization."""

    if not url:
        return None

    candidate = url.strip()
    if not candidate:
        return None

    has_scheme = bool(re.match(r"^[a-zA-Z][a-zA-Z0-9+.-]*://", candidate))
    to_parse = candidate if has_scheme else f"https://{candidate}"

    try:
        parsed = urlparse(to_parse)
    except Exception as exc:  # pragma: no cover
        logger.warning(
            "Failed to parse URL '%s': %s", redact_url_credentials(candidate), exc
        )
        return None

    if parsed.scheme not in ("http", "https"):
        logger.debug("Invalid URL scheme: %s", parsed.scheme)
        return None

    if not parsed.netloc:
        logger.debug("No network location found in URL")
        return None

    hostname = parsed.hostname
    if not hostname:
        logger.debug("Hostname missing in URL")
        return None

    if any(ch.isspace() for ch in hostname):
        logger.debug("Whitespace found in URL hostname")
        return None

    if any(ch in '"<>' for ch in hostname):
        logger.debug("Invalid character in URL hostname")
        return None

    try:
        hostname_ascii = hostname.encode("idna").decode("ascii")
    except UnicodeError:
        logger.debug(f"Hostname contains invalid characters: {hostname}")
        return None

    netloc = hostname_ascii
    try:
        port = parsed.port
    except ValueError:
        logger.debug("Invalid port in URL")
        return None

    if port is not None:
        netloc = f"{netloc}:{port}"

    path = _quote_url_component(parsed.path, safe="/")
    query = _quote_url_component(parsed.query, safe="=&?")
    fragment = _quote_url_component(parsed.fragment, safe="")

    sanitized = urlunparse(
        (
            parsed.scheme,
            netloc,
            path,
            parsed.params,
            query,
            fragment,
        )
    )

    return sanitized if sanitized else None


def collect_urls(candidates: Iterable[str | None]) -> list[str]:
    """Sanitize URL candidates into a deduplicated list in first-seen order."""

    collected: list[str] = []
    seen: set[str] = set()
    for candidate in candidates:
        if not candidate:
            continue
        normalized = candidate.strip()
        if normalized.startswith("//"):
            normalized = f"https:{normalized}"
        sanitized = sanitize_url(normalized)
        if not sanitized or sanitized in seen:
            continue
        seen.add(sanitized)
        collected.append(sanitized)
    return collected


def normalize_document_url(url: str) -> str | None:
    """Return the normalized HTTP URL for the pipeline, or a ``urn:``
    identifier passed through unchanged (documents are keyed by the raw URN).
    """
    if urlparse(url).scheme == "urn":
        return url
    sanitized = sanitize_url(url)
    if sanitized is None:
        return None
    parsed = urlparse(sanitized)
    hostname = parsed.hostname
    if hostname is None:  # pragma: no cover - guaranteed by sanitize_url
        return None
    try:
        port = parsed.port
    except ValueError:  # pragma: no cover - guaranteed by sanitize_url
        return None
    default_port = (parsed.scheme == "http" and port == 80) or (
        parsed.scheme == "https" and port == 443
    )
    netloc = hostname if port is None or default_port else f"{hostname}:{port}"
    return urlunparse(
        parsed._replace(
            netloc=netloc,
            path=parsed.path or "/",
            fragment="",
        )
    )


def _quote_url_component(value: str, *, safe: str) -> str:
    """Quote a URL component while preserving only valid existing escapes."""
    normalized = _INVALID_PERCENT_ESCAPE.sub("%25", value)
    return quote(normalized, safe=f"{safe}%")


def redact_url_credentials(url: str) -> str:
    """Remove URL userinfo before including a URL in diagnostics."""
    try:
        parsed = urlparse(url)
        if "@" not in parsed.netloc:
            return url
        return urlunparse(parsed._replace(netloc=parsed.netloc.rpartition("@")[2]))
    except Exception:
        return re.sub(r"(?<=//)[^/@\s]+@", "***@", url)
