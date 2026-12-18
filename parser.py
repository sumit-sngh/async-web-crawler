"""HTML parsing and URL normalization helpers for the crawler."""

from __future__ import annotations

import html as html_lib
import re
from dataclasses import dataclass
from urllib.parse import urljoin, urlsplit, urlunsplit

from bs4 import BeautifulSoup

_DEFAULT_PORTS = {"http": 80, "https": 443}
_IGNORED_TEXT_TAGS = ("script", "style", "noscript", "template")
_BLOCK_TEXT_TAGS = (
    "address",
    "article",
    "aside",
    "blockquote",
    "dd",
    "details",
    "dialog",
    "div",
    "dl",
    "dt",
    "fieldset",
    "figcaption",
    "figure",
    "footer",
    "form",
    "h1",
    "h2",
    "h3",
    "h4",
    "h5",
    "h6",
    "header",
    "hr",
    "li",
    "main",
    "nav",
    "ol",
    "p",
    "pre",
    "section",
    "summary",
    "table",
    "tbody",
    "td",
    "tfoot",
    "th",
    "thead",
    "tr",
    "ul",
)
_FILE_EXTENSIONS = {
    ".7z",
    ".avi",
    ".bmp",
    ".css",
    ".csv",
    ".doc",
    ".docx",
    ".eot",
    ".epub",
    ".gif",
    ".gz",
    ".ico",
    ".jpeg",
    ".jpg",
    ".js",
    ".json",
    ".m4a",
    ".m4v",
    ".mov",
    ".mp3",
    ".mp4",
    ".mpeg",
    ".ogg",
    ".otf",
    ".pdf",
    ".png",
    ".ppt",
    ".pptx",
    ".rar",
    ".rss",
    ".svg",
    ".tar",
    ".tgz",
    ".tif",
    ".tiff",
    ".ttf",
    ".wav",
    ".webm",
    ".webp",
    ".woff",
    ".woff2",
    ".xls",
    ".xlsx",
    ".xml",
    ".zip",
}


@dataclass(frozen=True, slots=True)
class Heading:
    """A heading found in the document, in document order."""

    level: int
    text: str


@dataclass(slots=True)
class ParsedPage:
    """Structured content extracted from one HTML document."""

    url: str
    title: str | None
    meta_description: str | None
    headings: list[Heading]
    text: str
    links: list[str]


def normalize_url(url: str, base_url: str | None = None) -> str | None:
    """Return a safe absolute HTTP(S) URL, or None when it is unusable.

    Fragments are dropped, relative references are resolved against
    ``base_url``, hostnames are lowercased/IDNA-encoded, and default ports are
    removed. Paths keep their trailing slash because it changes how relative
    links resolve and may identify a different server resource. Use
    :func:`dedupe_url` for a comparison key that also removes trailing slashes.
    """
    if not isinstance(url, str):
        return None

    candidate = html_lib.unescape(url).strip()
    if not candidate:
        return None

    if any(character.isspace() and character != " " for character in candidate):
        return None
    candidate = candidate.replace(" ", "%20")

    if base_url:
        try:
            candidate = urljoin(base_url, candidate)
        except ValueError:
            return None

    try:
        parts = urlsplit(candidate)
        scheme = parts.scheme.lower()
        if scheme not in _DEFAULT_PORTS or not parts.netloc:
            return None
        if parts.username is not None or parts.password is not None:
            return None

        hostname = parts.hostname
        if not hostname:
            return None

        if ":" in hostname:
            # urlsplit strips IPv6 brackets; put them back when rebuilding.
            host = hostname.lower()
            host_for_netloc = f"[{host}]"
        else:
            host = hostname.rstrip(".").encode("idna").decode("ascii").lower()
            if not host:
                return None
            host_for_netloc = host

        port = parts.port
    except (UnicodeError, ValueError):
        return None

    if port is not None and port == _DEFAULT_PORTS[scheme]:
        port = None
    netloc = host_for_netloc if port is None else f"{host_for_netloc}:{port}"

    path = parts.path or "/"
    if not path.startswith("/"):
        path = f"/{path}"

    return urlunsplit((scheme, netloc, path, parts.query, ""))


def dedupe_url(url: str, base_url: str | None = None) -> str | None:
    """Return a normalized URL with a consistent trailing-slash-free path.

    This is the crawler's identity for a resource. The requested URL keeps its
    trailing slash so it can be fetched and resolved exactly as authored.
    """
    normalized = normalize_url(url, base_url)
    if normalized is None:
        return None

    parts = urlsplit(normalized)
    path = parts.path if parts.path == "/" else (parts.path.rstrip("/") or "/")
    return urlunsplit((parts.scheme, parts.netloc, path, parts.query, ""))


def normalize_domain(domain: str) -> str:
    """Normalize a domain or absolute URL to a lowercase hostname."""
    value = domain.strip()
    if not value:
        raise ValueError("Allowed domains cannot be empty")

    parse_value = value if "://" in value else f"//{value}"
    try:
        parts = urlsplit(parse_value)
        hostname = parts.hostname
    except ValueError as exc:
        raise ValueError(f"Invalid domain: {domain!r}") from exc

    if not hostname:
        raise ValueError(f"Invalid domain: {domain!r}")

    if ":" in hostname:
        return hostname.lower()

    try:
        normalized = hostname.rstrip(".").encode("idna").decode("ascii").lower()
    except UnicodeError as exc:
        raise ValueError(f"Invalid domain: {domain!r}") from exc

    if not normalized:
        raise ValueError(f"Invalid domain: {domain!r}")
    return normalized


def host_is_allowed(hostname: str, allowed_domains: tuple[str, ...]) -> bool:
    """Return whether a hostname equals or is a subdomain of an allowed domain."""
    host = hostname.rstrip(".").lower()
    return any(host == domain or host.endswith(f".{domain}") for domain in allowed_domains)


def url_is_allowed(url: str, allowed_domains: tuple[str, ...]) -> bool:
    """Return whether a normalized URL's host is in the allowed domain list."""
    hostname = urlsplit(url).hostname
    return bool(hostname) and host_is_allowed(hostname, allowed_domains)


def has_file_extension(url: str) -> bool:
    """Return True when the final path segment looks like a non-HTML asset."""
    path = urlsplit(url).path.lower()
    final_segment = path.rsplit("/", 1)[-1]
    if "." not in final_segment:
        return False
    extension = final_segment[final_segment.rfind(".") :]
    return extension in _FILE_EXTENSIONS


def _effective_base(soup: BeautifulSoup, fallback_url: str) -> str:
    base_tag = soup.find("base", href=True)
    if base_tag is not None:
        raw_href = base_tag.get("href")
        if isinstance(raw_href, str):
            resolved = normalize_url(raw_href, fallback_url)
            if resolved:
                return resolved
    return fallback_url


def _collect_links(soup: BeautifulSoup, base_url: str) -> list[str]:
    links: list[str] = []
    seen: set[str] = set()
    effective_base = _effective_base(soup, base_url)

    for anchor in soup.find_all("a", href=True):
        raw_href = anchor.get("href")
        if not isinstance(raw_href, str) or raw_href.strip().startswith("#"):
            continue
        normalized = normalize_url(raw_href, effective_base)
        dedupe_key = dedupe_url(normalized) if normalized else None
        if normalized is None or dedupe_key is None or dedupe_key in seen:
            continue
        seen.add(dedupe_key)
        links.append(normalized)
    return links


def extract_links(html: str, base_url: str) -> list[str]:
    """Extract unique, canonical HTTP(S) links from an HTML fragment."""
    soup = BeautifulSoup(html, "lxml")
    return _collect_links(soup, base_url)


def _clean_inline_text(value: str | None) -> str:
    return re.sub(r"\s+", " ", value or "").strip()


def _clean_block_text(value: str) -> str:
    lines = (_clean_inline_text(line) for line in value.splitlines())
    return "\n".join(line for line in lines if line)


def _meta_description(soup: BeautifulSoup) -> str | None:
    fallback: str | None = None
    for meta in soup.find_all("meta"):
        content = meta.get("content")
        if not isinstance(content, str) or not content.strip():
            continue
        name = meta.get("name")
        if isinstance(name, str) and name.lower() == "description":
            return _clean_inline_text(content)
        prop = meta.get("property")
        if fallback is None and isinstance(prop, str) and prop.lower() == "og:description":
            fallback = _clean_inline_text(content)
    return fallback


def _headings(soup: BeautifulSoup) -> list[Heading]:
    headings: list[Heading] = []
    for tag in soup.find_all(re.compile(r"^h[1-6]$")):
        text = _clean_inline_text(tag.get_text(" ", strip=True))
        if text:
            headings.append(Heading(level=int(tag.name[1]), text=text))
    return headings


def _visible_text(soup: BeautifulSoup) -> str:
    root = soup.body if soup.body is not None else soup
    for tag in root.find_all(_IGNORED_TEXT_TAGS):
        tag.decompose()

    for line_break in root.find_all("br"):
        line_break.replace_with("\n")
    for tag in root.find_all(_BLOCK_TEXT_TAGS):
        tag.append("\n")

    return _clean_block_text(root.get_text())


def parse_page(
    html: str,
    url: str,
    *,
    max_text_chars: int | None = 200_000,
) -> ParsedPage:
    """Parse HTML into the crawler's page model.

    ``visible_text`` excludes script, style, noscript, and template content.
    It still includes boilerplate such as navigation and footers, because
    removing those requires site-specific extractors.
    """
    soup = BeautifulSoup(html, "lxml")

    title = _clean_inline_text(soup.title.get_text(" ", strip=True)) if soup.title else None
    description = _meta_description(soup)
    headings = _headings(soup)
    links = _collect_links(soup, url)
    text = _visible_text(soup)

    if max_text_chars is not None and max_text_chars >= 0:
        text = text[:max_text_chars]

    return ParsedPage(
        url=url,
        title=title or None,
        meta_description=description or None,
        headings=headings,
        text=text,
        links=links,
    )
