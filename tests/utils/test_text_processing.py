"""Tests for text processing utilities."""

from climatesense_kg.utils.text_processing import (
    canonicalize_text,
    normalize_analysis_text,
    normalize_document_url,
    normalize_organization_url,
    sanitize_url,
)


class TestCanonicalizeText:
    """Test identity-safe text canonicalization."""

    def test_html_entities(self) -> None:
        """Test HTML entity normalization."""
        text = "This &amp; that"
        result = canonicalize_text(text)
        assert result == "This & that"

    def test_non_breaking_spaces(self) -> None:
        """Test non-breaking space normalization."""
        text = "Hello\xa0world"
        result = canonicalize_text(text)
        assert result == "Hello world"

    def test_url_preservation(self) -> None:
        """URLs remain part of identity-bearing text."""
        text = "Check this out https://example.com for more info"
        result = canonicalize_text(text)
        assert result == text

    def test_whitespace_normalization(self) -> None:
        """Test whitespace normalization."""
        text = "  Multiple   \t\n  spaces  "
        result = canonicalize_text(text)
        assert result == "Multiple spaces"

    def test_html_unescape(self) -> None:
        """Test HTML unescaping."""
        text = "&lt;div&gt;Hello&lt;/div&gt;"
        result = canonicalize_text(text)
        assert result == "<div>Hello</div>"

    def test_empty_string(self) -> None:
        """Test empty string handling."""
        result = canonicalize_text("")
        assert result == ""

    def test_combined_normalization(self) -> None:
        """Test combined text normalization."""
        text = "  &amp; Check\xa0this https://example.com &lt;tag&gt;  \n\t  "
        result = canonicalize_text(text)
        assert result == "& Check this https://example.com <tag>"


class TestNormalizeAnalysisText:
    """Test URL-stripped normalization for NLP inputs."""

    def test_removes_urls(self) -> None:
        text = "Check this out https://example.com for more info"

        assert normalize_analysis_text(text) == "Check this out for more info"


class TestNormalizeOrganizationUrl:
    """Test normalize_organization_url function."""

    def test_all_variants_produce_same_result(self) -> None:
        """Different URL forms for the same site should produce identical output."""
        expected = "https://stopfake.org"
        variants = [
            "http://www.stopfake.org",
            "https://www.stopfake.org",
            "https://www.stopfake.org/",
            "https://www.stopfake.org/en/about-us/",
            "http://www.stopfake.org/en/about-us/",
        ]
        for variant in variants:
            assert normalize_organization_url(variant) == expected, (
                f"Failed for {variant}"
            )

    def test_preserves_non_standard_port(self) -> None:
        """Non-standard ports should be preserved."""
        assert (
            normalize_organization_url("https://example.com:8080/path")
            == "https://example.com:8080"
        )

    def test_strips_default_ports(self) -> None:
        """Default ports (80, 443) should be stripped."""
        assert (
            normalize_organization_url("https://example.com:443/path")
            == "https://example.com"
        )
        assert (
            normalize_organization_url("http://example.com:80/path")
            == "https://example.com"
        )

    def test_strips_query_and_fragment(self) -> None:
        """Query strings and fragments should be stripped."""
        assert (
            normalize_organization_url("https://example.com/page?lang=en#section")
            == "https://example.com"
        )

    def test_adds_scheme_if_missing(self) -> None:
        """URLs without scheme should get https:// prepended."""
        assert normalize_organization_url("example.com") == "https://example.com"

    def test_none_input(self) -> None:
        """None input should return None."""
        assert normalize_organization_url(None) is None

    def test_empty_string(self) -> None:
        """Empty string should return None."""
        assert normalize_organization_url("") is None

    def test_whitespace_only(self) -> None:
        """Whitespace-only string should return None."""
        assert normalize_organization_url("  ") is None

    def test_invalid_scheme(self) -> None:
        """Non-HTTP(S) schemes should return None."""
        assert normalize_organization_url("ftp://example.com") is None

    def test_unicode_hostname(self) -> None:
        """Unicode hostnames should be converted to punycode."""
        assert (
            normalize_organization_url("https://mañana.com/path")
            == "https://xn--maana-pta.com"
        )


class TestSanitizeUrl:
    """Test sanitize_url function."""

    def test_valid_https_url(self) -> None:
        """Test valid HTTPS URL."""
        url = "https://example.com/path"
        result = sanitize_url(url)
        assert result == "https://example.com/path"

    def test_valid_http_url(self) -> None:
        """Test valid HTTP URL."""
        url = "http://example.com/path"
        result = sanitize_url(url)
        assert result == "http://example.com/path"

    def test_auto_https_prefix(self) -> None:
        """Test automatic HTTPS prefixing."""
        url = "example.com/path"
        result = sanitize_url(url)
        assert result == "https://example.com/path"

    def test_special_characters_encoding(self) -> None:
        """Test special character encoding in URL."""
        url = "https://example.com/path with spaces?query=hello world"
        result = sanitize_url(url)
        assert result == "https://example.com/path%20with%20spaces?query=hello%20world"

    def test_preserves_existing_percent_escapes(self) -> None:
        url = "https://example.com/already%20encoded?q=also%2Fencoded"

        assert sanitize_url(url) == url

    def test_encodes_invalid_percent_escapes(self) -> None:
        assert (
            sanitize_url("https://example.com/invalid%escape")
            == "https://example.com/invalid%25escape"
        )

    def test_empty_url(self) -> None:
        """Test empty URL handling."""
        result = sanitize_url("")
        assert result is None

    def test_invalid_scheme(self) -> None:
        """Test invalid URL scheme is rejected."""
        url = "ftp://example.com"
        result = sanitize_url(url)
        assert result is None

    def test_no_netloc(self) -> None:
        """Test URL with no netloc."""
        url = "https://"
        result = sanitize_url(url)
        assert result is None

    def test_netloc_with_whitespace(self) -> None:
        """Test URL whose netloc contains whitespace characters."""
        url = "http://foo bar.com/path"
        result = sanitize_url(url)
        assert result is None

    def test_invalid_port(self) -> None:
        """Test URL containing an invalid port component."""
        url = "http://example.com:abc/path"
        result = sanitize_url(url)
        assert result is None

    def test_unicode_hostname(self) -> None:
        """Test URL with unicode hostname gets converted to punycode."""
        url = "https://mañana.com/path"
        result = sanitize_url(url)
        assert result == "https://xn--maana-pta.com/path"

    def test_strips_url_credentials(self) -> None:
        assert (
            sanitize_url("https://user:secret@example.com/private")
            == "https://example.com/private"
        )


def test_document_url_identity_ignores_fragments_and_default_ports() -> None:
    assert (
        normalize_document_url("https://EXAMPLE.com:443/review#section")
        == "https://example.com/review"
    )
    assert normalize_document_url("https://example.com") == "https://example.com/"


def test_urn_identifiers_pass_through_unchanged() -> None:
    url = "urn:climate-fever:review:1690"
    assert normalize_document_url(url) == url
