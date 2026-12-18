"""Crawler configuration and validation."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from parser import dedupe_url, host_is_allowed, normalize_domain, normalize_url

DEFAULT_USER_AGENT = (
    "AsyncCrawler/1.0 (+https://example.com/crawler; replace with your contact)"
)


@dataclass(slots=True)
class CrawlConfig:
    """Runtime settings for a crawl.

    Values are normalized and validated during initialization so the rest of
    the application can rely on them.
    """

    seeds: tuple[str, ...]
    allowed_domains: tuple[str, ...] = ()
    max_depth: int = 2
    max_pages: int = 100
    concurrency: int = 8
    per_domain_concurrency: int = 2
    delay: float = 0.5
    timeout: float = 20.0
    max_retries: int = 3
    backoff_base: float = 0.5
    backoff_max: float = 10.0
    max_redirects: int = 5
    max_response_bytes: int = 5 * 1024 * 1024
    max_text_chars: int = 200_000
    output: Path = Path("crawl.jsonl")
    sqlite_path: Path | None = None
    user_agent: str = DEFAULT_USER_AGENT
    respect_robots: bool = True
    resume: bool = False
    checkpoint_every: int = 20
    log_level: str = "INFO"

    def __post_init__(self) -> None:
        normalized_seeds: list[str] = []
        seen_seed_keys: set[str] = set()
        for seed in self.seeds:
            normalized = normalize_url(seed)
            if normalized is None:
                raise ValueError(f"Invalid seed URL: {seed!r}")
            seed_key = dedupe_url(normalized)
            if seed_key is not None and seed_key not in seen_seed_keys:
                seen_seed_keys.add(seed_key)
                normalized_seeds.append(normalized)

        if not normalized_seeds:
            raise ValueError("At least one seed URL is required")

        domains = tuple(
            dict.fromkeys(normalize_domain(domain) for domain in self.allowed_domains)
        )
        if not domains:
            domains = tuple(
                dict.fromkeys(
                    normalize_domain(normalize_url(seed) or seed)
                    for seed in normalized_seeds
                )
            )

        for seed in normalized_seeds:
            hostname = normalize_domain(seed)
            if not host_is_allowed(hostname, domains):
                raise ValueError(f"Seed URL {seed!r} is outside the allowed domains")

        self.seeds = tuple(normalized_seeds)
        self.allowed_domains = domains
        self.output = Path(self.output)
        self.sqlite_path = Path(self.sqlite_path) if self.sqlite_path is not None else None

        if self.max_depth < 0:
            raise ValueError("max_depth must be zero or greater")
        if self.max_pages < 1:
            raise ValueError("max_pages must be at least 1")
        if self.concurrency < 1:
            raise ValueError("concurrency must be at least 1")
        if self.per_domain_concurrency < 1:
            raise ValueError("per_domain_concurrency must be at least 1")
        if self.delay < 0:
            raise ValueError("delay must be zero or greater")
        if self.timeout <= 0:
            raise ValueError("timeout must be greater than zero")
        if self.max_retries < 0:
            raise ValueError("max_retries must be zero or greater")
        if self.backoff_base < 0 or self.backoff_max < 0:
            raise ValueError("backoff values must be zero or greater")
        if self.max_redirects < 0:
            raise ValueError("max_redirects must be zero or greater")
        if self.max_response_bytes < 1:
            raise ValueError("max_response_bytes must be at least 1")
        if self.max_text_chars < 0:
            raise ValueError("max_text_chars must be zero or greater")
        if self.checkpoint_every < 1:
            raise ValueError("checkpoint_every must be at least 1")

        self.user_agent = self.user_agent.strip()
        if not self.user_agent or "\n" in self.user_agent or "\r" in self.user_agent:
            raise ValueError("user_agent must be a non-empty single line")
        if self.sqlite_path is not None and self.sqlite_path == self.output:
            raise ValueError("SQLite path and JSONL output must be different files")

        self.log_level = self.log_level.upper()

    @property
    def state_path(self) -> Path:
        """Path of the JSON checkpoint associated with the JSONL output."""
        return Path(f"{self.output}.state.json")
