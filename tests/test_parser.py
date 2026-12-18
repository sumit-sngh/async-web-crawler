"""Tests for URL normalization, canonicalization, link extraction, and parsing."""

from __future__ import annotations

import pytest

from parser import (
    dedupe_url,
    extract_links,
    host_is_allowed,
    normalize_domain,
    normalize_url,
    parse_page,
)


@pytest.mark.parametrize(
    ("raw_url", "base_url", "expected"),
    [
        (
            "HTTPS://Example.COM:443/a/b/#section",
            None,
            "https://example.com/a/b/",
        ),
        (
            "../team/",
            "https://example.com/docs/start/",
            "https://example.com/docs/team/",
        ),
        (
            "?page=2#results",
            "https://example.com/docs/",
            "https://example.com/docs/?page=2",
        ),
        ("/about", "https://example.com/root/", "https://example.com/about"),
        ("https://example.com", None, "https://example.com/"),
        (
            "https://example.com:8443/api/",
            None,
            "https://example.com:8443/api/",
        ),
        (
            "https://münich.example/path/",
            None,
            "https://xn--mnich-kva.example/path/",
        ),
        ("mailto:team@example.com", "https://example.com/", None),
        ("javascript:void(0)", "https://example.com/", None),
        ("ftp://example.com/file", None, None),
        ("https://user:secret@example.com/", None, None),
        ("https://example.com:not-a-port/", None, None),
    ],
)
def test_normalize_url(
    raw_url: str, base_url: str | None, expected: str | None
) -> None:
    assert normalize_url(raw_url, base_url) == expected


def test_normalize_url_preserves_trailing_slash_for_resolution() -> None:
    base = normalize_url("https://example.com/blog/")
    assert base == "https://example.com/blog/"
    assert normalize_url("post", base) == "https://example.com/blog/post"


def test_dedupe_url_removes_non_root_trailing_slashes() -> None:
    assert dedupe_url("https://example.com/about/") == "https://example.com/about"
    assert dedupe_url("https://example.com/about") == "https://example.com/about"
    assert dedupe_url("https://example.com/") == "https://example.com/"
    assert dedupe_url("https://example.com/search/?q=a#top") == (
        "https://example.com/search?q=a"
    )


def test_domain_normalization_and_matching() -> None:
    assert normalize_domain("https://Docs.Example.com/guide") == "docs.example.com"
    assert host_is_allowed("docs.example.com", ("example.com",)) is True
    assert host_is_allowed("www.example.com", ("www.example.com",)) is True
    assert host_is_allowed("badexample.com", ("example.com",)) is False


def test_extract_links_resolves_base_and_deduplicates() -> None:
    html = """
    <html>
      <head><base href="https://example.com/docs/"></head>
      <body>
        <a href="guide/">Guide</a>
        <a href="https://example.com/docs/guide#team">Guide anchor</a>
        <a href="/about/">About slash</a>
        <a href="/about">About no slash</a>
        <a href="mailto:team@example.com">Email</a>
        <a href="javascript:void(0)">Script</a>
        <a href="//cdn.example.com/assets/app.js">CDN</a>
      </body>
    </html>
    """

    assert extract_links(html, "https://example.com/docs/") == [
        "https://example.com/docs/guide/",
        "https://example.com/about/",
        "https://cdn.example.com/assets/app.js",
    ]


def test_extract_links_ignores_missing_and_invalid_hrefs() -> None:
    html = """
    <a>No href</a>
    <a href="">Empty</a>
    <a href="#local-fragment">Local</a>
    <a href="/valid/">Valid</a>
    """
    assert extract_links(html, "https://example.com/") == [
        "https://example.com/valid/",
    ]


def test_parse_page_extracts_structured_content() -> None:
    html = """
    <html>
      <head>
        <title>  Test   Page  </title>
        <meta name="description" content="  A concise description.  ">
      </head>
      <body>
        <h1>Hello <span>world</span></h1>
        <h2>Details</h2>
        <script>hiddenScript()</script>
        <style>.hidden { color: red; }</style>
        <p>Body&nbsp;text and <a href="/one/">one link</a>.</p>
      </body>
    </html>
    """

    page = parse_page(html, "https://example.com/docs/")

    assert page.title == "Test Page"
    assert page.meta_description == "A concise description."
    assert [(heading.level, heading.text) for heading in page.headings] == [
        (1, "Hello world"),
        (2, "Details"),
    ]
    assert "hiddenScript" not in page.text
    assert ".hidden" not in page.text
    assert "Body text and one link." in page.text
    assert page.links == ["https://example.com/one/"]


def test_parse_page_uses_open_graph_description_fallback() -> None:
    html = """
    <html>
      <head><meta property="og:description" content="Social description"></head>
      <body><p>Hello</p></body>
    </html>
    """
    assert parse_page(html, "https://example.com/").meta_description == (
        "Social description"
    )
