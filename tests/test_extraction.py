"""Document extraction retry-policy tests."""

from datetime import UTC, datetime, timedelta
from unittest.mock import Mock, patch

import pytest
import requests

from climatesense_kg import USER_AGENT
from climatesense_kg.extraction import (
    DocumentExtractionService,
    ExtractionErrorType,
    ExtractionFailure,
    ExtractionSuccess,
    FailureCategory,
    RetryPolicy,
    StoredExtraction,
    TextExtractionResult,
    _document_headers_for_url,
    fetch_and_extract_text,
)
from climatesense_kg.processing import ResultStatus


def _service() -> DocumentExtractionService:
    return DocumentExtractionService(
        Mock(),
        rate_limit_delay=0,
        retry_policy=RetryPolicy(
            transient_delay=timedelta(hours=1),
            blocked_delay=timedelta(days=30),
            dns_delay=timedelta(days=7),
            content_delay=timedelta(days=30),
        ),
    )


def test_forbidden_response_is_deferred_as_access_blocked() -> None:
    result = _service()._classify_failure(
        TextExtractionResult(
            False,
            error_type=ExtractionErrorType.HTTP_ERROR,
            http_status=403,
        ),
    )

    assert result.status is ResultStatus.RETRYABLE_FAILURE
    assert result.payload["failure_category"] == FailureCategory.ACCESS_BLOCKED
    assert result.retry_at is not None


def test_dead_link_is_a_permanent_failure() -> None:
    result = _service()._classify_failure(
        TextExtractionResult(
            False,
            error_type=ExtractionErrorType.HTTP_ERROR,
            http_status=404,
        ),
    )

    assert result.status is ResultStatus.PERMANENT_FAILURE
    assert result.payload["failure_category"] == FailureCategory.PERMANENT


def test_server_retry_time_takes_precedence_over_local_cooldown() -> None:
    retry_at = datetime.now(UTC) + timedelta(hours=4)
    result = _service()._classify_failure(
        TextExtractionResult(
            False,
            error_type=ExtractionErrorType.HTTP_ERROR,
            http_status=429,
            retry_at=retry_at,
        ),
    )

    assert result.retry_at == retry_at


@pytest.mark.parametrize("error_type", list(ExtractionErrorType))
def test_classification_and_retryability_come_from_one_table(
    error_type: ExtractionErrorType,
) -> None:
    """Classification, retryability, and the enum's declared category agree.

    The category declared on the member is the only table a new error type
    touches: these assertions all derive from it.
    """
    result = _service()._classify_failure(
        TextExtractionResult(False, error_type=error_type)
    )

    if error_type is ExtractionErrorType.HTTP_ERROR:
        # Its category follows the response status; without one it retries
        # as transient.
        assert result.status is ResultStatus.RETRYABLE_FAILURE
        assert result.payload["failure_category"] == FailureCategory.TRANSIENT.value
        return

    category = error_type.failure_category
    assert result.payload["failure_category"] == category.value
    if category is FailureCategory.PERMANENT:
        assert result.status is ResultStatus.PERMANENT_FAILURE
    else:
        assert result.status is ResultStatus.RETRYABLE_FAILURE
        assert result.retry_at is not None
    assert error_type.is_retryable is (category is FailureCategory.TRANSIENT)
    assert TextExtractionResult(False, error_type=error_type).retryable_immediately is (
        category is FailureCategory.TRANSIENT
    )


class TestExtractionErrorType:
    """Test ExtractionErrorType enum."""

    def test_is_retryable_true(self) -> None:
        """Test retryable error types."""
        retryable = [
            ExtractionErrorType.TIMEOUT,
            ExtractionErrorType.CONNECTION,
            ExtractionErrorType.REQUEST_ERROR,
            ExtractionErrorType.DOWNLOAD_FAILED,
            ExtractionErrorType.UNKNOWN,
        ]
        for error_type in retryable:
            assert error_type.is_retryable is True

    def test_is_retryable_false(self) -> None:
        """Test non-retryable error types."""
        non_retryable = [
            ExtractionErrorType.INVALID_INPUT,
            ExtractionErrorType.INVALID_URL,
            ExtractionErrorType.DNS,
            ExtractionErrorType.HTTP_ERROR,
            ExtractionErrorType.ACCESS_CHALLENGE,
            ExtractionErrorType.RESPONSE_TOO_LARGE,
            ExtractionErrorType.UNSUPPORTED_CONTENT,
            ExtractionErrorType.EXTRACTION_FAILED,
        ]
        for error_type in non_retryable:
            assert error_type.is_retryable is False


def _legacy_success_row() -> dict[str, object]:
    """Column values exactly as the deployed extraction store writes them."""
    return {
        "document_key": "doc-1",
        "requested_url": "https://example.com/article",
        "extractor_version": "1",
        "input_hash": "legacy-input-hash",
        "config_hash": "legacy-config-hash",
        "status": "success",
        "retry_at": None,
        "final_url": "https://example.com/final",
        "canonical_url": "https://example.com/canonical",
        "content": "body text from the archive",
        "normalized_text_hash": "legacy-hash",
        "word_count": 5,
        "failure_category": None,
        "http_status": None,
        "error_type": None,
        "error_message": None,
        "request_attempted": True,
    }


def _legacy_failure_row() -> dict[str, object]:
    """Column values of a fetched HTTP 429 row, as the deployed store writes them."""
    retry_at = datetime(2026, 12, 1, tzinfo=UTC)
    return {
        "document_key": "doc-2",
        "requested_url": "https://throttled.example/article",
        "extractor_version": "1",
        "input_hash": "legacy-input-hash",
        "config_hash": "legacy-config-hash",
        "status": "retryable_failure",
        "retry_at": retry_at,
        "final_url": None,
        "canonical_url": None,
        "content": None,
        "normalized_text_hash": None,
        "word_count": 0,
        "failure_category": "transient",
        "http_status": 429,
        "error_type": "http",
        "error_message": "HTTP 429: too many requests",
        "request_attempted": True,
    }


def test_legacy_success_row_loads_through_the_typed_boundary() -> None:
    """A row written by the deployed cache loads unchanged and typed."""
    row = _legacy_success_row()

    stored = StoredExtraction.from_row(row)

    assert stored.version == "1"
    assert stored.result.succeeded
    # The payload keeps the deployed key set exactly:
    assert stored.result.payload == {
        "content": "body text from the archive",
        "final_url": "https://example.com/final",
        "canonical_url": "https://example.com/canonical",
        "normalized_text_hash": "legacy-hash",
        "word_count": 5,
    }
    success = ExtractionSuccess.from_payload(stored.result.payload)
    assert success.content == "body text from the archive"
    assert success.final_url == "https://example.com/final"
    assert success.canonical_url == "https://example.com/canonical"
    assert success.request_attempted is True


def test_legacy_failure_row_loads_through_the_typed_boundary() -> None:
    """A failed row written by the deployed cache loads unchanged and typed."""
    row = _legacy_failure_row()

    stored = StoredExtraction.from_row(row)

    assert stored.result.status is ResultStatus.RETRYABLE_FAILURE
    # The payload keeps the deployed key set exactly:
    assert stored.result.payload == {
        "failure_category": "transient",
        "http_status": 429,
        "error_type": "http",
        "error_message": "HTTP 429: too many requests",
        "request_attempted": True,
    }
    # The typed read behind the 429 host-cooldown trigger:
    failure = ExtractionFailure.from_payload(stored.result.payload)
    assert failure.http_status == 429
    assert failure.failure_category is FailureCategory.TRANSIENT
    assert stored.result.retry_at == datetime(2026, 12, 1, tzinfo=UTC)


def test_typed_payloads_round_trip_the_deployed_format() -> None:
    success = ExtractionSuccess(
        content="body",
        final_url="https://example.com/f",
        canonical_url=None,
        normalized_text_hash="hash",
        word_count=1,
    )
    failure = ExtractionFailure(
        failure_category=FailureCategory.ACCESS_BLOCKED,
        http_status=403,
        error_type="http",
        error_message="forbidden",
        request_attempted=True,
    )

    assert ExtractionSuccess.from_payload(success.to_payload()) == success
    assert ExtractionFailure.from_payload(failure.to_payload()) == failure
    assert failure.to_payload() == {
        "failure_category": "access_blocked",
        "http_status": 403,
        "error_type": "http",
        "error_message": "forbidden",
        "request_attempted": True,
    }


class TestFetchAndExtractText:
    """Test fetch_and_extract_text function."""

    def test_empty_url(self) -> None:
        """Test empty URL input."""
        result = fetch_and_extract_text("")
        assert result.success is False
        assert result.error_type == ExtractionErrorType.INVALID_INPUT
        assert result.error_message == "Empty URL provided"

    @patch("socket.getaddrinfo")
    @patch("climatesense_kg.utils.http_fetch._request_url_at_address")
    def test_rejects_link_local_address_before_request(
        self, mock_request: Mock, mock_getaddrinfo: Mock
    ) -> None:
        """Link-local metadata addresses must never reach the HTTP client."""
        mock_getaddrinfo.return_value = [
            (2, 1, 6, "", ("169.254.169.254", 80)),
        ]

        result = fetch_and_extract_text("http://169.254.169.254/latest/meta-data/")

        assert result.success is False
        assert result.error_type == ExtractionErrorType.INVALID_URL
        mock_request.assert_not_called()

    @patch("socket.getaddrinfo")
    @patch("climatesense_kg.utils.http_fetch._request_url_at_address")
    def test_rejects_hostname_resolving_to_private_address(
        self, mock_request: Mock, mock_getaddrinfo: Mock
    ) -> None:
        """Hostnames resolving to private addresses must not be requested."""
        mock_getaddrinfo.return_value = [
            (2, 1, 6, "", ("10.0.0.8", 443)),
        ]

        result = fetch_and_extract_text("https://reviews.example/article")

        assert result.success is False
        assert result.error_type == ExtractionErrorType.INVALID_URL
        mock_request.assert_not_called()

    @patch("socket.getaddrinfo")
    @patch("climatesense_kg.utils.http_fetch._request_url_at_address")
    def test_rejects_redirect_to_link_local_address(
        self, mock_request: Mock, mock_getaddrinfo: Mock
    ) -> None:
        """Every redirect target must pass the public-address check."""
        mock_getaddrinfo.side_effect = [
            [(2, 1, 6, "", ("93.184.216.34", 443))],
            [(2, 1, 6, "", ("169.254.169.254", 80))],
        ]
        mock_request.return_value = Mock(
            status_code=302,
            headers={"Location": "http://169.254.169.254/latest/meta-data/"},
        )

        result = fetch_and_extract_text("https://reviews.example/article")

        assert result.success is False
        assert result.error_type == ExtractionErrorType.INVALID_URL
        mock_request.assert_called_once()

    @patch("climatesense_kg.extraction.sanitize_url")
    def test_invalid_url(self, mock_sanitize: Mock) -> None:
        """Test invalid URL input."""
        mock_sanitize.return_value = None
        result = fetch_and_extract_text("invalid-url")
        assert result.success is False
        assert result.error_type == ExtractionErrorType.INVALID_URL
        assert result.error_message == "Invalid URL format"

    @patch("climatesense_kg.extraction.fetch_public_url")
    @patch("climatesense_kg.extraction.trafilatura")
    @patch("climatesense_kg.extraction.sanitize_url")
    def test_successful_extraction(
        self, mock_sanitize: Mock, mock_trafilatura: Mock, mock_fetch: Mock
    ) -> None:
        """Test successful text extraction with trafilatura."""
        mock_sanitize.return_value = "https://example.com"
        mock_response = Mock(headers={"Content-Type": "text/html"}, encoding="utf-8")
        mock_response.iter_content.return_value = [b"<html>content</html>"]
        mock_fetch.return_value = mock_response
        mock_trafilatura.extract.return_value = (
            "Extracted https://example.com text content"
        )

        result = fetch_and_extract_text("https://example.com")

        assert result.success is True
        assert result.content == "Extracted text content"
        assert result.error_type is None
        mock_response.raise_for_status.assert_called_once_with()

    @patch("climatesense_kg.extraction.fetch_public_url")
    @patch("climatesense_kg.extraction.sanitize_url")
    def test_timeout_error(self, mock_sanitize: Mock, mock_fetch: Mock) -> None:
        """Test timeout error handling."""
        mock_sanitize.return_value = "https://example.com"
        mock_fetch.side_effect = requests.Timeout("Timeout")

        result = fetch_and_extract_text("https://example.com")

        assert result.success is False
        assert result.error_type == ExtractionErrorType.TIMEOUT

    @patch("climatesense_kg.extraction.fetch_public_url")
    @patch("climatesense_kg.extraction.sanitize_url")
    def test_forwards_configured_timeout(
        self, mock_sanitize: Mock, mock_fetch: Mock
    ) -> None:
        mock_sanitize.return_value = "https://example.com"
        mock_fetch.return_value = Mock(
            headers={"Content-Type": "text/html"},
            encoding="utf-8",
            iter_content=Mock(return_value=[]),
        )

        fetch_and_extract_text("https://example.com", timeout=37)

        assert mock_fetch.call_args.kwargs["timeout"] == 37

    @patch("climatesense_kg.extraction.fetch_public_url")
    @patch("climatesense_kg.extraction.sanitize_url")
    def test_identifies_as_pipeline_without_browser_headers(
        self, mock_sanitize: Mock, mock_fetch: Mock
    ) -> None:
        mock_sanitize.return_value = "https://example.com"
        mock_fetch.return_value = Mock(
            headers={"Content-Type": "text/html"},
            encoding="utf-8",
            iter_content=Mock(return_value=[]),
        )

        fetch_and_extract_text("https://example.com")

        header_provider = mock_fetch.call_args.kwargs["header_provider"]
        headers = header_provider("https://example.com")
        assert headers == {
            "Accept": "text/html,application/xhtml+xml,text/plain;q=0.9,*/*;q=0.1",
            "User-Agent": USER_AGENT,
        }
        assert "Mozilla" not in headers["User-Agent"]

    def test_uses_browser_compatibility_headers_only_for_afp_hosts(self) -> None:
        afp_headers = _document_headers_for_url(
            "https://Factuel.AFP.com./doc.afp.com.339Q36F"
        )
        lookalike_headers = _document_headers_for_url(
            "https://factuel.fakeafp.com/article"
        )

        assert "Chrome/139" in afp_headers["User-Agent"]
        assert afp_headers["Sec-Fetch-Mode"] == "navigate"
        assert "Sec-CH-UA" in afp_headers
        assert "Accept-Encoding" not in afp_headers
        assert lookalike_headers["User-Agent"] == USER_AGENT
        assert "Sec-CH-UA" not in lookalike_headers

    @patch("climatesense_kg.extraction.fetch_public_url")
    @patch("climatesense_kg.extraction.sanitize_url")
    def test_connection_error(self, mock_sanitize: Mock, mock_fetch: Mock) -> None:
        """Test connection error handling."""
        mock_sanitize.return_value = "https://example.com"
        mock_fetch.side_effect = requests.ConnectionError("Connection failed")

        result = fetch_and_extract_text("https://example.com")

        assert result.success is False
        assert result.error_type == ExtractionErrorType.CONNECTION

    @patch("climatesense_kg.extraction.fetch_public_url")
    @patch("climatesense_kg.extraction.sanitize_url")
    def test_http_error(self, mock_sanitize: Mock, mock_fetch: Mock) -> None:
        """Test HTTP error handling."""
        mock_sanitize.return_value = "https://example.com"

        http_error = requests.HTTPError("404 Not Found")
        mock_response = Mock()
        mock_response.status_code = 404
        http_error.response = mock_response
        mock_fetch.side_effect = http_error

        result = fetch_and_extract_text("https://example.com")

        assert result.success is False
        assert result.error_type == ExtractionErrorType.HTTP_ERROR
        assert result.http_status == 404
        assert "404" in result.error_message

    @patch("climatesense_kg.extraction.fetch_public_url")
    @patch("climatesense_kg.extraction.sanitize_url")
    def test_http_retry_after_is_parsed(
        self, mock_sanitize: Mock, mock_fetch: Mock
    ) -> None:
        mock_sanitize.return_value = "https://example.com"
        response = Mock(status_code=429, headers={"Retry-After": "3600"})
        http_error = requests.HTTPError("Too Many Requests", response=response)
        mock_fetch.side_effect = http_error

        result = fetch_and_extract_text("https://example.com")

        assert result.http_status == 429
        assert result.retry_at is not None

    @patch("climatesense_kg.extraction.fetch_public_url")
    @patch("climatesense_kg.extraction.trafilatura")
    @patch("climatesense_kg.extraction.sanitize_url")
    def test_http_200_access_challenge_is_not_accepted_as_content(
        self, mock_sanitize: Mock, mock_trafilatura: Mock, mock_fetch: Mock
    ) -> None:
        mock_sanitize.return_value = "https://example.com"
        mock_fetch.return_value = Mock(
            headers={"Content-Type": "text/html"},
            encoding="utf-8",
            iter_content=Mock(
                return_value=[
                    b'<html><form id="challenge-form">'
                    b'<script src="/cdn-cgi/challenge-platform/run"></script>'
                    b"</form></html>"
                ]
            ),
        )

        result = fetch_and_extract_text("https://example.com")

        assert result.success is False
        assert result.error_type == ExtractionErrorType.ACCESS_CHALLENGE
        mock_trafilatura.extract.assert_not_called()

    @patch("climatesense_kg.extraction.fetch_public_url")
    @patch("climatesense_kg.extraction.trafilatura")
    @patch("climatesense_kg.extraction.sanitize_url")
    def test_no_text_extracted(
        self, mock_sanitize: Mock, mock_trafilatura: Mock, mock_fetch: Mock
    ) -> None:
        """Test when no text content is extracted."""
        mock_sanitize.return_value = "https://example.com"
        mock_fetch.return_value = Mock(
            headers={"Content-Type": "text/html"},
            encoding="utf-8",
            iter_content=Mock(return_value=[b"<html>content</html>"]),
        )
        mock_trafilatura.extract.return_value = None

        result = fetch_and_extract_text("https://example.com")

        assert result.success is False
        assert result.error_type == ExtractionErrorType.EXTRACTION_FAILED

    @patch("climatesense_kg.extraction.fetch_public_url")
    @patch("climatesense_kg.extraction.trafilatura")
    @patch("climatesense_kg.extraction.sanitize_url")
    def test_no_content_downloaded(
        self, mock_sanitize: Mock, mock_trafilatura: Mock, mock_fetch: Mock
    ) -> None:
        """Test when no content is downloaded."""
        mock_sanitize.return_value = "https://example.com"
        mock_fetch.return_value = Mock(
            headers={"Content-Type": "text/html"},
            encoding="utf-8",
            iter_content=Mock(return_value=[]),
        )
        mock_trafilatura.extract.return_value = None

        result = fetch_and_extract_text("https://example.com")

        assert result.success is False
        assert result.error_type == ExtractionErrorType.DOWNLOAD_FAILED

    @patch("climatesense_kg.extraction.fetch_public_url")
    @patch("climatesense_kg.extraction.sanitize_url")
    def test_rejects_non_text_response(
        self, mock_sanitize: Mock, mock_fetch: Mock
    ) -> None:
        mock_sanitize.return_value = "https://example.com/file"
        mock_fetch.return_value = Mock(
            headers={"Content-Type": "application/octet-stream"},
            encoding=None,
        )

        result = fetch_and_extract_text("https://example.com/file")

        assert result.success is False
        assert result.error_type == ExtractionErrorType.UNSUPPORTED_CONTENT
        mock_fetch.return_value.iter_content.assert_not_called()

    @patch("climatesense_kg.extraction.fetch_public_url")
    @patch("climatesense_kg.extraction.sanitize_url")
    def test_aborts_response_that_exceeds_size_limit(
        self, mock_sanitize: Mock, mock_fetch: Mock
    ) -> None:
        mock_sanitize.return_value = "https://example.com/large"
        mock_fetch.return_value = Mock(
            headers={"Content-Type": "text/html"},
            encoding="utf-8",
            iter_content=Mock(return_value=[b"x" * (5 * 1024 * 1024 + 1)]),
        )

        result = fetch_and_extract_text("https://example.com/large")

        assert result.success is False
        assert result.error_type == ExtractionErrorType.RESPONSE_TOO_LARGE
        assert "download limit" in result.error_message
