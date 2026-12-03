"""Tests for the bounded public HTTP fetch client."""

from unittest.mock import Mock, patch

import pytest

from climatesense_kg import USER_AGENT
from climatesense_kg.extraction import _document_headers_for_url
from climatesense_kg.utils.http_fetch import (
    _request_url_at_address,
    _UnsafeURLError,
    fetch_public_url,
)


@patch("climatesense_kg.utils.http_fetch._request_url_at_address")
@patch("socket.getaddrinfo")
def test_rejects_credentials_before_request(
    mock_getaddrinfo: Mock, mock_request: Mock
) -> None:
    with pytest.raises(_UnsafeURLError, match="credentials"):
        fetch_public_url(
            "https://user:secret@example.com/private",
            {"Accept": "text/html"},
            timeout=10,
        )

    mock_getaddrinfo.assert_not_called()
    mock_request.assert_not_called()


@patch("climatesense_kg.utils.http_fetch._request_url_at_address")
@patch("socket.getaddrinfo")
def test_rejects_url_outside_allowed_origin(
    mock_getaddrinfo: Mock, mock_request: Mock
) -> None:
    """An origin-constrained request must reject response-selected hosts."""
    with pytest.raises(_UnsafeURLError, match="configured origin"):
        fetch_public_url(
            "https://attacker.example/rest/pages/1",
            {"Accept": "application/xml"},
            timeout=10,
            allowed_origin="https://wiki.example",
        )

    mock_getaddrinfo.assert_not_called()
    mock_request.assert_not_called()


@patch("climatesense_kg.utils.http_fetch._request_url_at_address")
@patch("socket.getaddrinfo")
def test_rejects_redirect_outside_allowed_origin(
    mock_getaddrinfo: Mock, mock_request: Mock
) -> None:
    """Every redirect must remain on the configured origin."""
    mock_getaddrinfo.return_value = [
        (2, 1, 6, "", ("93.184.216.34", 443)),
    ]
    mock_request.return_value = Mock(
        status_code=302,
        headers={"Location": "https://attacker.example/private"},
    )

    with pytest.raises(_UnsafeURLError, match="configured origin"):
        fetch_public_url(
            "https://wiki.example/rest/pages/1",
            {"Accept": "application/xml"},
            timeout=10,
            allowed_origin="https://wiki.example",
        )

    mock_request.assert_called_once()


@patch("climatesense_kg.utils.http_fetch._request_url_at_address")
@patch("socket.getaddrinfo")
def test_recalculates_headers_after_cross_domain_redirect(
    mock_getaddrinfo: Mock, mock_request: Mock
) -> None:
    """A host-specific request profile must not leak to a redirect target."""
    mock_getaddrinfo.return_value = [
        (2, 1, 6, "", ("93.184.216.34", 443)),
    ]
    redirect_response = Mock(
        status_code=302,
        headers={"Location": "https://reviews.example/final"},
    )
    final_response = Mock(status_code=200, headers={})
    mock_request.side_effect = [redirect_response, final_response]

    result = fetch_public_url(
        "https://factuel.afp.com/article",
        timeout=10,
        header_provider=_document_headers_for_url,
    )

    assert result is final_response
    first_headers = mock_request.call_args_list[0].args[2]
    redirected_headers = mock_request.call_args_list[1].args[2]
    assert "Mozilla" in first_headers["User-Agent"]
    assert redirected_headers["User-Agent"] == USER_AGENT
    assert "Sec-CH-UA" not in redirected_headers
    redirect_response.close.assert_called_once_with()


def test_requires_one_header_source() -> None:
    with pytest.raises(ValueError, match="exactly one"):
        fetch_public_url("https://example.com", timeout=10)
    with pytest.raises(ValueError, match="exactly one"):
        fetch_public_url(
            "https://example.com",
            headers={"Accept": "text/html"},
            timeout=10,
            header_provider=_document_headers_for_url,
        )


@patch("climatesense_kg.utils.http_fetch.requests.Session")
def test_request_is_pinned_and_redirects_are_disabled(
    mock_session_factory: Mock,
) -> None:
    """The request must connect to the validated IP without auto-redirecting."""
    mock_session = mock_session_factory.return_value
    mock_response = Mock()
    mock_session.get.return_value = mock_response

    result = _request_url_at_address(
        "https://reviews.example/article?id=1",
        "93.184.216.34",
        {"Accept": "text/html"},
        10,
    )

    assert result is mock_response
    mock_session.get.assert_called_once_with(
        "https://93.184.216.34:443/article?id=1",
        headers={"Accept": "text/html", "Host": "reviews.example"},
        timeout=10,
        allow_redirects=False,
        stream=True,
    )
    assert mock_session.trust_env is False
    adapter = mock_session.mount.call_args.args[1]
    assert adapter._hostname == "reviews.example"
    mock_session.close.assert_called_once_with()
