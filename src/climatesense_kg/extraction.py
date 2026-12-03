"""Bounded document extraction directly against authoritative database state."""

from __future__ import annotations

from collections import defaultdict, deque
from collections.abc import Mapping
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import Enum, StrEnum
from html.parser import HTMLParser
import logging
import time
from typing import Any
from urllib.parse import urljoin, urlparse

from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool
import requests
import trafilatura  # pyright: ignore[reportMissingTypeStubs]

from . import USER_AGENT
from .identity.fingerprints import fingerprint_text
from .processing import ProcessingResult, ResultStatus, StageSummary, stable_hash
from .utils.http_fetch import (
    _DNSResolutionError,
    _parse_retry_after,
    _read_bounded_text_response,
    _ResponseTooLargeError,
    _UnsafeURLError,
    _UnsupportedContentError,
    fetch_public_url,
)
from .utils.progress import ProgressLogger
from .utils.text_processing import normalize_analysis_text, sanitize_url

logger = logging.getLogger(__name__)

# Extraction results depend only on the document URL: there is no semantic
# configuration to hash, so every stored row carries the hash of the empty
# config.
_NO_CONFIG_HASH = stable_hash({})

_DEFAULT_DOCUMENT_HEADERS = {
    "Accept": "text/html,application/xhtml+xml,text/plain;q=0.9,*/*;q=0.1",
    "User-Agent": USER_AGENT,
}

# AFP's edge rejects generic HTTP clients, but accepts a coherent browser
# navigation request. Keep this compatibility profile limited to AFP-owned
# hosts instead of impersonating a browser for every extracted document.
_AFP_DOCUMENT_HEADERS = {
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.7",
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/139.0.0.0 Safari/537.36"
    ),
    "Sec-CH-UA": ('"Chromium";v="139", "Not=A?Brand";v="24", "Google Chrome";v="139"'),
    "Sec-Fetch-Site": "none",
    "Sec-Fetch-Mode": "navigate",
    "Sec-Fetch-User": "?1",
    "Sec-Fetch-Dest": "document",
    "Upgrade-Insecure-Requests": "1",
}


class FailureCategory(StrEnum):
    TRANSIENT = "transient"
    ACCESS_BLOCKED = "access_blocked"
    DNS = "dns"
    UNEXTRACTABLE_CONTENT = "unextractable_content"
    PERMANENT = "permanent"


class ExtractionErrorType(Enum):
    """Error types for text extraction operations.

    Each member declares, in its value, the failure category its failures
    land in when the outcome does not depend on an HTTP status. This table
    is the single source for classification and retry decisions: a new
    member answers both by declaring one category. ``HTTP_ERROR`` declares
    none because its category follows the response status.
    """

    category: FailureCategory | None

    INVALID_INPUT = ("invalid_input", FailureCategory.PERMANENT)
    INVALID_URL = ("invalid_url", FailureCategory.PERMANENT)
    DNS = ("dns", FailureCategory.DNS)
    TIMEOUT = ("timeout", FailureCategory.TRANSIENT)
    CONNECTION = ("connection", FailureCategory.TRANSIENT)
    HTTP_ERROR = ("http", None)
    ACCESS_CHALLENGE = ("access_challenge", FailureCategory.ACCESS_BLOCKED)
    REQUEST_ERROR = ("request", FailureCategory.TRANSIENT)
    DOWNLOAD_FAILED = ("download_failed", FailureCategory.TRANSIENT)
    RESPONSE_TOO_LARGE = ("response_too_large", FailureCategory.PERMANENT)
    UNSUPPORTED_CONTENT = ("unsupported_content", FailureCategory.PERMANENT)
    EXTRACTION_FAILED = ("extraction_failed", FailureCategory.UNEXTRACTABLE_CONTENT)
    UNKNOWN = ("unknown", FailureCategory.TRANSIENT)

    def __new__(
        cls,
        value: str,
        category: FailureCategory | None,
    ) -> ExtractionErrorType:
        member = object.__new__(cls)
        member._value_ = value
        member.category = category
        return member

    @property
    def failure_category(self) -> FailureCategory:
        """The category for this error type when no HTTP status applies."""

        if self.category is None:
            raise ValueError(f"{self.name} failures depend on the HTTP status")
        return self.category

    @property
    def is_retryable(self) -> bool:
        """Return whether repeating the request during the current run helps.

        Only plain transient failures benefit from an immediate retry. The
        scheduled categories (DNS, access challenges, unextractable content)
        wait for their retry delay instead, and permanent failures never
        retry.
        """
        return self.category is FailureCategory.TRANSIENT


@dataclass
class TextExtractionResult:
    """Result of text extraction operation."""

    success: bool
    content: str = ""
    error_message: str = ""
    error_type: ExtractionErrorType | None = None
    final_url: str | None = None
    canonical_url: str | None = None
    http_status: int | None = None
    retry_at: datetime | None = None

    @property
    def retryable_immediately(self) -> bool:
        """Return whether another request is useful during the current run."""

        if self.error_type is ExtractionErrorType.HTTP_ERROR:
            return self.http_status == 408 or bool(
                self.http_status is not None and self.http_status >= 500
            )
        return bool(self.error_type and self.error_type.is_retryable)


class _CanonicalLinkParser(HTMLParser):
    """Capture the first HTML canonical link without constructing a DOM."""

    def __init__(self) -> None:
        super().__init__()
        self.href: str | None = None

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if self.href is not None or tag.casefold() != "link":
            return
        values = {name.casefold(): value for name, value in attrs}
        relations = (values.get("rel") or "").casefold().split()
        href = values.get("href")
        if "canonical" in relations and href:
            self.href = href.strip()


def _extract_canonical_url(document: str, final_url: str) -> str | None:
    parser = _CanonicalLinkParser()
    try:
        parser.feed(document)
    except Exception:
        return None
    if not parser.href:
        return None
    return sanitize_url(urljoin(final_url, parser.href))


def _looks_like_access_challenge(document: str, response_url: str) -> bool:
    """Conservatively identify bot challenges returned with HTTP 200."""

    lowered = document[:200_000].casefold()
    url_path = urlparse(response_url).path.casefold()
    strong_markers = (
        "cf-chl-",
        "/cdn-cgi/challenge-platform/",
        'id="challenge-form"',
        "id='challenge-form'",
    )
    if "/cdn-cgi/challenge-platform/" in url_path or any(
        marker in lowered for marker in strong_markers
    ):
        return True

    challenge_markers = (
        "verify you are human",
        "checking your browser",
        "enable javascript and cookies",
        "g-recaptcha",
        "hcaptcha",
        "cf-turnstile",
        "attention required! | cloudflare",
    )
    return sum(marker in lowered for marker in challenge_markers) >= 2


def _document_headers_for_url(url: str) -> dict[str, str]:
    """Return the request profile appropriate for a document URL."""
    hostname = (urlparse(url).hostname or "").rstrip(".").casefold()
    profile = (
        _AFP_DOCUMENT_HEADERS
        if hostname == "afp.com" or hostname.endswith(".afp.com")
        else _DEFAULT_DOCUMENT_HEADERS
    )
    return dict(profile)


def fetch_and_extract_text(url: str, timeout: float = 10) -> TextExtractionResult:
    """
    Fetch and extract main text content from a URL using trafilatura.

    This function attempts to fetch web content and extract the main text
    using trafilatura's content extraction capabilities.

    Args:
        url: URL to fetch and extract text from

    Returns:
        TextExtractionResult: Result containing extracted text or error information
    """
    if not url:
        return TextExtractionResult(
            success=False,
            error_message="Empty URL provided",
            error_type=ExtractionErrorType.INVALID_INPUT,
        )

    sanitized_url = sanitize_url(url)
    if not sanitized_url:
        logger.warning("Invalid URL provided for text extraction")
        return TextExtractionResult(
            success=False,
            error_message="Invalid URL format",
            error_type=ExtractionErrorType.INVALID_URL,
        )

    try:
        response = fetch_public_url(
            sanitized_url,
            timeout=timeout,
            header_provider=_document_headers_for_url,
        )
        try:
            response.raise_for_status()
            downloaded = _read_bounded_text_response(response)
            response_url = response.url
            final_url = (
                sanitize_url(response_url)
                if isinstance(response_url, str)
                else sanitized_url
            ) or sanitized_url
        finally:
            response.close()

        if downloaded:
            canonical_url = _extract_canonical_url(downloaded, final_url)
            if _looks_like_access_challenge(downloaded, final_url):
                logger.warning("Access challenge returned for URL: %s", sanitized_url)
                return TextExtractionResult(
                    success=False,
                    error_message="Website returned an access challenge",
                    error_type=ExtractionErrorType.ACCESS_CHALLENGE,
                    final_url=final_url,
                )
            main_text: str | None = trafilatura.extract(  # pyright: ignore[reportUnknownMemberType]
                downloaded
            )
            if main_text:
                analysis_text = normalize_analysis_text(main_text)
                return TextExtractionResult(
                    success=True,
                    content=analysis_text,
                    final_url=final_url,
                    canonical_url=canonical_url,
                )
            else:
                logger.warning(f"No text content extracted from URL: {sanitized_url}")
                return TextExtractionResult(
                    success=False,
                    error_message="No text content found",
                    error_type=ExtractionErrorType.EXTRACTION_FAILED,
                )

        logger.warning(f"No content downloaded from URL: {sanitized_url}")
        return TextExtractionResult(
            success=False,
            error_message="No content downloaded",
            error_type=ExtractionErrorType.DOWNLOAD_FAILED,
        )

    except _UnsafeURLError as e:
        logger.warning("Rejected unsafe URL during text extraction: %s", e)
        return TextExtractionResult(
            success=False,
            error_message=str(e),
            error_type=ExtractionErrorType.INVALID_URL,
        )
    except _ResponseTooLargeError as e:
        logger.warning("Rejected oversized URL response: %s", e)
        return TextExtractionResult(
            success=False,
            error_message=str(e),
            error_type=ExtractionErrorType.RESPONSE_TOO_LARGE,
        )
    except _UnsupportedContentError as e:
        logger.warning("Rejected unsupported URL response: %s", e)
        return TextExtractionResult(
            success=False,
            error_message=str(e),
            error_type=ExtractionErrorType.UNSUPPORTED_CONTENT,
        )
    except ValueError as e:
        logger.warning("Rejected URL response during text extraction: %s", e)
        return TextExtractionResult(
            success=False,
            error_message=str(e),
            error_type=ExtractionErrorType.DOWNLOAD_FAILED,
        )
    except requests.Timeout as e:
        logger.error(f"Timeout fetching URL {sanitized_url}: {e}")
        return TextExtractionResult(
            success=False, error_message=str(e), error_type=ExtractionErrorType.TIMEOUT
        )
    except _DNSResolutionError as e:
        logger.error("DNS error for URL %s: %s", sanitized_url, e)
        return TextExtractionResult(
            success=False,
            error_message=str(e),
            error_type=ExtractionErrorType.DNS,
        )
    except requests.ConnectionError as e:
        logger.error(f"Connection error for URL {sanitized_url}: {e}")
        return TextExtractionResult(
            success=False,
            error_message=str(e),
            error_type=ExtractionErrorType.CONNECTION,
        )
    except requests.HTTPError as e:
        logger.error(f"HTTP error for URL {sanitized_url}: {e}")
        status_code = e.response.status_code if e.response is not None else None
        retry_at = (
            _parse_retry_after(e.response.headers.get("Retry-After"))
            if e.response is not None
            else None
        )
        return TextExtractionResult(
            success=False,
            error_message=f"HTTP {status_code or 'unknown'}: {e}",
            error_type=ExtractionErrorType.HTTP_ERROR,
            http_status=status_code,
            retry_at=retry_at,
        )
    except requests.RequestException as e:
        logger.error(f"Request error for URL {sanitized_url}: {e}")
        return TextExtractionResult(
            success=False,
            error_message=str(e),
            error_type=ExtractionErrorType.REQUEST_ERROR,
        )
    except Exception as e:
        logger.error(f"Unexpected error extracting text from URL {sanitized_url}: {e}")
        return TextExtractionResult(
            success=False, error_message=str(e), error_type=ExtractionErrorType.UNKNOWN
        )


@dataclass(frozen=True)
class RetryPolicy:
    transient_delay: timedelta = timedelta(hours=1)
    blocked_delay: timedelta = timedelta(days=30)
    dns_delay: timedelta = timedelta(days=7)
    content_delay: timedelta = timedelta(days=30)

    def __post_init__(self) -> None:
        if any(
            delay < timedelta(0)
            for delay in (
                self.transient_delay,
                self.blocked_delay,
                self.dns_delay,
                self.content_delay,
            )
        ):
            raise ValueError("Extraction retry delays must be non-negative")

    def next_retry(
        self,
        category: FailureCategory,
        server_retry_at: datetime | None = None,
    ) -> datetime:
        if server_retry_at is not None:
            return server_retry_at
        delays = {
            FailureCategory.TRANSIENT: self.transient_delay,
            FailureCategory.ACCESS_BLOCKED: self.blocked_delay,
            FailureCategory.DNS: self.dns_delay,
            FailureCategory.UNEXTRACTABLE_CONTENT: self.content_delay,
        }
        return datetime.now(UTC) + delays[category]


@dataclass(frozen=True)
class DocumentTarget:
    key: str
    url: str


@dataclass(frozen=True)
class ExtractionSuccess:
    """The payload of a successful extraction, and its stored-row view.

    ``to_payload`` emits the deployed cache keys exactly; the fields
    without a payload key (the failure columns) only carry values when the
    record images a stored row, and stay empty on freshly computed results.
    """

    content: str | None
    final_url: str | None
    canonical_url: str | None
    normalized_text_hash: str | None = None
    word_count: int | None = None
    failure_category: FailureCategory | None = None
    http_status: int | None = None
    error_type: str | None = None
    error_message: str | None = None
    request_attempted: bool = True

    def to_payload(self) -> dict[str, Any]:
        return {
            "content": self.content,
            "final_url": self.final_url,
            "canonical_url": self.canonical_url,
            "normalized_text_hash": self.normalized_text_hash,
            "word_count": self.word_count,
        }

    @classmethod
    def from_payload(cls, payload: dict[str, Any]) -> ExtractionSuccess:
        return cls(
            content=payload["content"],
            final_url=payload["final_url"],
            canonical_url=payload["canonical_url"],
            normalized_text_hash=payload["normalized_text_hash"],
            word_count=payload["word_count"],
        )


@dataclass(frozen=True)
class ExtractionFailure:
    """The payload of a failed extraction, and its stored-row view.

    The content columns stay empty because a failure stores no document;
    ``to_payload`` emits the deployed cache keys exactly.
    """

    failure_category: FailureCategory | None
    http_status: int | None
    error_type: str | None
    error_message: str | None
    request_attempted: bool
    content: str | None = None
    final_url: str | None = None
    canonical_url: str | None = None
    normalized_text_hash: str | None = None
    word_count: int | None = None

    def to_payload(self) -> dict[str, Any]:
        return {
            "failure_category": (
                self.failure_category.value if self.failure_category else None
            ),
            "http_status": self.http_status,
            "error_type": self.error_type,
            "error_message": self.error_message,
            "request_attempted": self.request_attempted,
        }

    @classmethod
    def from_payload(cls, payload: dict[str, Any]) -> ExtractionFailure:
        return cls(
            failure_category=FailureCategory(payload["failure_category"]),
            http_status=payload["http_status"],
            error_type=payload["error_type"],
            error_message=payload["error_message"],
            request_attempted=payload["request_attempted"],
        )


@dataclass(frozen=True)
class StoredExtraction:
    version: str
    input_hash: str
    config_hash: str
    result: ProcessingResult

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> StoredExtraction:
        """Rebuild one cached result from a document_extractions row.

        The row shape is the deployed storage format; legacy rows load
        unchanged.
        """
        status = ResultStatus(row["status"])
        if status is ResultStatus.SUCCESS:
            payload = ExtractionSuccess(
                content=row["content"],
                final_url=row["final_url"],
                canonical_url=row["canonical_url"],
                normalized_text_hash=row["normalized_text_hash"],
                word_count=row["word_count"],
            ).to_payload()
        else:
            payload = ExtractionFailure(
                failure_category=(
                    FailureCategory(row["failure_category"])
                    if row["failure_category"] is not None
                    else None
                ),
                http_status=row["http_status"],
                error_type=row["error_type"],
                error_message=row["error_message"],
                request_attempted=row["request_attempted"],
            ).to_payload()
        return cls(
            version=row["extractor_version"],
            input_hash=row["input_hash"],
            config_hash=row["config_hash"],
            result=ProcessingResult(status, payload, row["retry_at"]),
        )


@dataclass
class _HostCooldown:
    retry_at: datetime
    deferred: int = 0


class DocumentExtractionService:
    """Extract each active normalized document URL at most once per need."""

    name = "document.extract"
    version = "1"

    def __init__(
        self,
        pool: ConnectionPool,
        *,
        batch_size: int = 500,
        max_workers: int = 32,
        rate_limit_delay: float = 0.5,
        timeout: int = 15,
        max_retries: int = 2,
        retry_policy: RetryPolicy | None = None,
        progress_interval_seconds: float = 10.0,
    ) -> None:
        if batch_size <= 0:
            raise ValueError("Extraction batch size must be positive")
        if max_workers <= 0:
            raise ValueError("Extraction worker count must be positive")
        if rate_limit_delay < 0:
            raise ValueError("Extraction rate limit must be non-negative")
        if timeout <= 0:
            raise ValueError("Extraction timeout must be positive")
        if max_retries < 0:
            raise ValueError("Extraction retries must be non-negative")
        self.pool = pool
        self.batch_size = batch_size
        self.max_workers = max_workers
        self.rate_limit_delay = rate_limit_delay
        self.timeout = timeout
        self.max_retries = max_retries
        self.retry_policy = retry_policy or RetryPolicy()
        self.progress_interval_seconds = progress_interval_seconds
        self._host_cooldowns: dict[str, _HostCooldown] = {}

    def run(self, *, offline: bool = False, ignore_cache: bool = False) -> StageSummary:
        """Restore current results and optionally fetch missing or due URLs."""

        self._host_cooldowns.clear()
        total = self._target_count()
        summary = StageSummary(
            self.name, eligible=total, available=None if offline else True
        )
        progress = ProgressLogger(
            logger,
            "Document extraction",
            total,
            interval_seconds=self.progress_interval_seconds,
        )
        processed = 0
        due: list[DocumentTarget] = []
        cursor_name = f"document_extraction_{int(time.time() * 1_000_000)}"
        with self.pool.connection() as connection:
            with (
                connection.transaction(),
                connection.cursor(name=cursor_name, row_factory=dict_row) as cursor,
            ):
                cursor.execute(
                    """
                    SELECT document_key, MIN(observed_url) AS requested_url
                    FROM source_observations
                    WHERE active
                      AND (
                        observed_url LIKE 'http://%'
                        OR observed_url LIKE 'https://%'
                      )
                    GROUP BY document_key
                    -- A lexical URL order groups each batch by hostname and can
                    -- leave all but one worker idle. A stable hash distributes
                    -- hosts while retaining deterministic traversal.
                    ORDER BY hashtextextended(document_key, 0), document_key
                    """
                )
                while rows := cursor.fetchmany(self.batch_size):
                    targets = [
                        DocumentTarget(row["document_key"], row["requested_url"])
                        for row in rows
                    ]
                    batch_summary, pending = self._restore_due(
                        targets, offline=offline, ignore_cache=ignore_cache
                    )
                    summary.merge(batch_summary)
                    due.extend(pending)
                    processed += len(targets)
                    progress.update(processed, summary.counters)
        progress.update(processed, summary.counters, force=True)
        if offline:
            summary.missing += len(due)
        elif due:
            self._fetch_due(due, summary, progress, processed)
        deferred = sum(item.deferred for item in self._host_cooldowns.values())
        if deferred:
            logger.info(
                "Document extraction deferred %d URLs across %d throttled hosts",
                deferred,
                len(self._host_cooldowns),
            )
        return summary

    def _fetch_due(
        self,
        due: list[DocumentTarget],
        summary: StageSummary,
        progress: ProgressLogger,
        processed: int,
    ) -> None:
        logger.info("Fetching %d due documents", len(due))
        chunk_size = self.batch_size * 4
        for chunk_start in range(0, len(due), chunk_size):
            chunk = due[chunk_start : chunk_start + chunk_size]
            with ThreadPoolExecutor(
                max_workers=self.max_workers,
                thread_name_prefix="document-extraction",
            ) as executor:
                computed = self._compute_many(chunk, executor)
            self._store(list(zip(chunk, computed, strict=True)))
            for result in computed:
                if result.succeeded:
                    summary.succeeded += 1
                elif result.permanent:
                    summary.permanent_failures += 1
                    summary.missing += 1
                else:
                    summary.retryable_failures += 1
                    summary.missing += 1
            progress.update(processed, summary.counters, force=True)

    def _target_count(self) -> int:
        with self.pool.connection() as connection, connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT COUNT(DISTINCT document_key)
                FROM source_observations
                WHERE active
                  AND (
                    observed_url LIKE 'http://%'
                    OR observed_url LIKE 'https://%'
                  )
                """
            )
            row = cursor.fetchone()
        return int(row[0]) if row else 0

    def _restore_due(
        self,
        targets: list[DocumentTarget],
        *,
        offline: bool,
        ignore_cache: bool,
    ) -> tuple[StageSummary, list[DocumentTarget]]:
        summary = StageSummary(self.name, available=None if offline else True)
        stored = {} if ignore_cache else self._load([target.key for target in targets])
        pending: list[DocumentTarget] = []
        now = datetime.now(UTC)
        for target in targets:
            current = stored.get(target.key)
            expected_input = stable_hash({"url": target.key})
            if current is None or not self._is_current(current, expected_input):
                pending.append(target)
                continue
            result = current.result
            if result.succeeded:
                summary.cached += 1
            elif result.permanent:
                summary.permanent_failures += 1
                summary.missing += 1
            elif result.deferred(now):
                summary.retryable_failures += 1
                summary.missing += 1
            else:
                pending.append(target)
        return summary, pending

    def _load(self, keys: list[str]) -> dict[str, StoredExtraction]:
        if not keys:
            return {}
        with self.pool.connection() as connection:
            with connection.cursor(row_factory=dict_row) as cursor:
                cursor.execute(
                    """
                    SELECT document_key, extractor_version, input_hash, config_hash,
                           status, retry_at, final_url, canonical_url, content,
                           normalized_text_hash, word_count, failure_category,
                           http_status, error_type, error_message, request_attempted
                    FROM document_extractions
                    WHERE document_key = ANY(%s::text[])
                    """,
                    (keys,),
                )
                rows = cursor.fetchall()
        return {row["document_key"]: StoredExtraction.from_row(row) for row in rows}

    def _is_current(self, stored: StoredExtraction, input_hash: str) -> bool:
        return (
            stored.version == self.version
            and stored.input_hash == input_hash
            and stored.config_hash == _NO_CONFIG_HASH
        )

    def _store(
        self,
        computed: list[tuple[DocumentTarget, ProcessingResult]],
    ) -> None:
        if not computed:
            return
        rows: list[tuple[Any, ...]] = []
        for target, result in computed:
            record: ExtractionSuccess | ExtractionFailure = (
                ExtractionSuccess.from_payload(result.payload)
                if result.succeeded
                else ExtractionFailure.from_payload(result.payload)
            )
            fingerprint = fingerprint_text(record.content)
            rows.append(
                (
                    target.key,
                    target.url,
                    record.final_url,
                    record.canonical_url,
                    record.content,
                    fingerprint.normalized_text_hash,
                    fingerprint.word_count,
                    self.version,
                    stable_hash({"url": target.key}),
                    _NO_CONFIG_HASH,
                    result.status.value,
                    result.retry_at,
                    record.failure_category.value if record.failure_category else None,
                    record.http_status,
                    record.error_type,
                    record.error_message,
                    record.request_attempted,
                )
            )
        with self.pool.connection() as connection:
            with connection.transaction(), connection.cursor() as cursor:
                cursor.executemany(
                    """
                    INSERT INTO document_extractions (
                        document_key, requested_url, final_url, canonical_url,
                        content, normalized_text_hash, word_count,
                        extractor_version, input_hash, config_hash, status,
                        retry_at, failure_category, http_status, error_type,
                        error_message, request_attempted
                    )
                    VALUES (
                        %s, %s, %s, %s, %s, %s, %s, %s, %s,
                        %s, %s, %s, %s, %s, %s, %s, %s
                    )
                    ON CONFLICT (document_key) DO UPDATE
                    SET requested_url = EXCLUDED.requested_url,
                        final_url = EXCLUDED.final_url,
                        canonical_url = EXCLUDED.canonical_url,
                        content = EXCLUDED.content,
                        normalized_text_hash = EXCLUDED.normalized_text_hash,
                        word_count = EXCLUDED.word_count,
                        extractor_version = EXCLUDED.extractor_version,
                        input_hash = EXCLUDED.input_hash,
                        config_hash = EXCLUDED.config_hash,
                        status = EXCLUDED.status,
                        retry_at = EXCLUDED.retry_at,
                        failure_category = EXCLUDED.failure_category,
                        http_status = EXCLUDED.http_status,
                        error_type = EXCLUDED.error_type,
                        error_message = EXCLUDED.error_message,
                        request_attempted = EXCLUDED.request_attempted,
                        updated_at = CURRENT_TIMESTAMP
                    """,
                    rows,
                )

    def _compute_many(
        self,
        targets: list[DocumentTarget],
        executor: ThreadPoolExecutor,
    ) -> list[ProcessingResult]:
        by_host: dict[str, deque[tuple[int, DocumentTarget]]] = defaultdict(deque)
        for index, target in enumerate(targets):
            by_host[urlparse(target.url).hostname or ""].append((index, target))
        results: dict[int, ProcessingResult] = {}
        futures: dict[Future[ProcessingResult], tuple[int, str]] = {}

        def defer_host(host: str) -> None:
            cooldown = self._host_cooldowns[host]
            while by_host[host]:
                index, _target = by_host[host].popleft()
                results[index] = self._cooldown_result(
                    host=host,
                    retry_at=cooldown.retry_at,
                )
                cooldown.deferred += 1

        ready = deque[str]()
        for host in by_host:
            if host in self._host_cooldowns:
                defer_host(host)
            else:
                ready.append(host)

        def submit(host: str) -> None:
            index, target = by_host[host].popleft()
            futures[executor.submit(self._compute, target)] = (index, host)

        try:
            while ready and len(futures) < self.max_workers:
                submit(ready.popleft())
            while futures:
                complete, _ = wait(futures, return_when=FIRST_COMPLETED)
                for future in complete:
                    index, host = futures.pop(future)
                    result = future.result()
                    results[index] = result
                    if (
                        not result.succeeded
                        and ExtractionFailure.from_payload(result.payload).http_status
                        == 429
                    ):
                        retry_at = result.retry_at or self.retry_policy.next_retry(
                            FailureCategory.TRANSIENT
                        )
                        self._host_cooldowns[host] = _HostCooldown(retry_at)
                        logger.warning(
                            "Document extraction paused for %s until %s after HTTP 429",
                            host,
                            retry_at.isoformat(),
                        )
                        defer_host(host)
                    elif by_host[host]:
                        ready.append(host)
                while ready and len(futures) < self.max_workers:
                    submit(ready.popleft())
        finally:
            for future in futures:
                future.cancel()
        return [results[index] for index in range(len(targets))]

    def _compute(self, target: DocumentTarget) -> ProcessingResult:
        fetched = self._fetch(target.url)
        if fetched.success:
            return ProcessingResult.success(
                ExtractionSuccess(
                    content=fetched.content,
                    final_url=fetched.final_url,
                    canonical_url=fetched.canonical_url,
                ).to_payload()
            )
        return self._classify_failure(fetched)

    def _fetch(self, url: str) -> TextExtractionResult:
        result = TextExtractionResult(False, error_message="No attempt made")
        for attempt in range(self.max_retries + 1):
            result = fetch_and_extract_text(url, timeout=self.timeout)
            if result.success or not result.retryable_immediately:
                break
            if attempt < self.max_retries:
                time.sleep(min(2**attempt, 2))
        time.sleep(self.rate_limit_delay)
        return result

    def _classify_failure(self, result: TextExtractionResult) -> ProcessingResult:
        error_type = result.error_type or ExtractionErrorType.UNKNOWN
        if error_type is ExtractionErrorType.HTTP_ERROR:
            status = result.http_status
            if status in {401, 403}:
                category = FailureCategory.ACCESS_BLOCKED
            elif status in {404, 410} or (
                status is not None
                and 400 <= status < 500
                and status not in {408, 425, 429}
            ):
                category = FailureCategory.PERMANENT
            else:
                category = FailureCategory.TRANSIENT
        else:
            category = error_type.failure_category
        failure = ExtractionFailure(
            failure_category=category,
            http_status=result.http_status,
            error_type=error_type.value,
            error_message=result.error_message,
            request_attempted=True,
        )
        if category is FailureCategory.PERMANENT:
            return ProcessingResult.permanent_failure(failure.to_payload())
        return ProcessingResult.retryable(
            failure.to_payload(),
            retry_at=self.retry_policy.next_retry(category, result.retry_at),
        )

    @staticmethod
    def _cooldown_result(
        *,
        host: str,
        retry_at: datetime,
    ) -> ProcessingResult:
        return ProcessingResult.retryable(
            ExtractionFailure(
                failure_category=FailureCategory.TRANSIENT,
                http_status=429,
                error_type="host_cooldown",
                error_message=(
                    f"Request deferred because {host} returned HTTP 429 earlier "
                    "in this extraction run"
                ),
                request_attempted=False,
            ).to_payload(),
            retry_at=retry_at,
        )
