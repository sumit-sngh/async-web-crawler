# Async Web Crawler

A production-style, breadth-first web crawler in Python — built with
`asyncio`, `httpx`, and BeautifulSoup. It crawls politely, survives
interruptions, and writes clean structured output.

## Features

- **Breadth-first crawling** with configurable depth and page limits
- **robots.txt enforcement**, including `Crawl-delay`; if robots.txt is
  unreachable, the origin is conservatively skipped rather than crawled blind
- **Per-domain rate limiting** and concurrency caps, so no single site is hammered
- **Resilient fetching** — exponential backoff with jitter, `Retry-After`
  handling, and manual redirect checking
- **URL normalisation and deduplication**, with domain/subdomain filtering
- **Structured extraction** — title, meta, headings, text, and links written
  to JSONL, with an optional SQLite mirror
- **Atomic checkpoints** — resume after Ctrl-C or a crash without losing
  already-crawled pages

## Quick start

```bash
pip install -r requirements.txt
python main.py --seeds https://example.com --depth 2 --max-pages 200
```

Resume an interrupted crawl:

```bash
python main.py --seeds https://example.com --output crawl.jsonl --resume
```

## Tests

```bash
pytest
```

19 tests cover URL handling and parsing.

## Please crawl responsibly

Respect robots.txt, site terms, and applicable law. Use a User-Agent with
working contact information and keep request rates modest.
