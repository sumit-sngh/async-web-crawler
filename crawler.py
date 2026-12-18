"""Asynchronous, breadth-first crawling engine."""

from __future__ import annotations

import asyncio
import logging
import random
from collections import defaultdict, deque
from dataclasses import dataclass
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from urllib.parse import urlsplit
from urllib.robotparser import RobotFileParser

import httpx

from config import CrawlConfig
from parser import dedupe_url, has_file_extension, normalize_url, parse_page, url_is_allowed
from storage import (
    PageRecord,
    Storage,
    load_checkpoint,
    load_completed_pages,
    save_checkpoint,
)

logger = logging.getLogger(__name__)

_STATE_VERSION = 1
_HTML_MEDIA_TYPES = frozenset({"text/html", "application/xhtml+xml"})
_REDIRECT_STATUSES = frozenset({301, 302, 303, 307, 308})
_RETRYABLE_STATUSES = frozenset({408, 425, 429, 500, 502, 503, 504})
_MAX_ROBOTS_BYTES = 512 * 1024


@dataclass(frozen=True, slots=True)
class FrontierItem:
    """A queued URL and the link depth at which it was found."""

    url: str
    depth: int


@dataclass(slots=True)
class CrawlStats:
    """Counters collected during one crawler invocation."""

    pages_saved: int = 0
    total_pages: int = 0
    links_discovered: int = 0
    requests: int = 0
    retries: int = 0
    robots_blocked: int = 0
    non_html_skipped: int = 0
    fetch_errors: int = 0
    parse_errors: int = 0
    redirects_followed: int = 0
    duplicates_skipped: int = 0
    interrupted: bool = False
    limit_reached: bool = False
    finished: bool = False


@dataclass(frozen=True, slots=True)
class RobotsRules:
    """The parts of a robots.txt result the crawler uses."""

    parser: RobotFileParser | None = None
    allow_all: bool = False
    disallow_all: bool = False
    crawl_delay: float | None = None

    def allows(self, user_agent: str, url: str) -> bool:
        if self.disallow_all:
            return False
        if self.parser is None:
            return self.allow_all
        return self.parser.can_fetch(user_agent, url)


class RobotsManager:
    """Fetches and caches robots.txt rules once per origin."""

    def __init__(self, client: httpx.AsyncClient, config: CrawlConfig) -> None:
        self._client = client
        self._config = config
        self._cache: dict[str, RobotsRules] = {}
        self._locks: defaultdict[str, asyncio.Lock] = defaultdict(asyncio.Lock)

    async def rules_for(self, url: str) -> RobotsRules:
        if not self._config.respect_robots:
            return RobotsRules(allow_all=True)

        parts = urlsplit(url)
        origin = f"{parts.scheme}://{parts.netloc}"
        cached = self._cache.get(origin)
        if cached is not None:
            return cached

        async with self._locks[origin]:
            cached = self._cache.get(origin)
            if cached is not None:
                return cached
            rules = await self._download(origin)
            self._cache[origin] = rules
            return rules

    async def _download(self, origin: str) -> RobotsRules:
        robots_url = f"{origin}/robots.txt"
        try:
            async with self._client.stream(
                "GET", robots_url, follow_redirects=True
            ) as response:
                status = response.status_code

                if status in (401, 403, 429) or status >= 500:
                    logger.warning(
                        "robots.txt unavailable (HTTP %s) at %s; disallowing origin",
                        status,
                        robots_url,
                    )
                    return RobotsRules(disallow_all=True)

                if not 200 <= status < 300:
                    return RobotsRules(allow_all=True)

                declared_length = response.headers.get("content-length")
                if (
                    declared_length
                    and declared_length.isdigit()
                    and int(declared_length) > _MAX_ROBOTS_BYTES
                ):
                    logger.warning("robots.txt exceeds %s bytes at %s", _MAX_ROBOTS_BYTES, robots_url)
                    return RobotsRules(disallow_all=True)

                body = bytearray()
                async for chunk in response.aiter_bytes():
                    body.extend(chunk)
                    if len(body) > _MAX_ROBOTS_BYTES:
                        logger.warning(
                            "robots.txt exceeds %s bytes at %s",
                            _MAX_ROBOTS_BYTES,
                            robots_url,
                        )
                        return RobotsRules(disallow_all=True)

                text = _decode_bytes(bytes(body), response.charset_encoding)
        except httpx.HTTPError as exc:
            logger.warning(
                "Could not fetch robots.txt at %s (%s); disallowing origin",
                robots_url,
                exc,
            )
            return RobotsRules(disallow_all=True)
        except Exception:
            logger.exception(
                "Unexpected robots.txt error at %s; disallowing origin", robots_url
            )
            return RobotsRules(disallow_all=True)

        parser = RobotFileParser()
        parser.set_url(robots_url)
        parser.parse(text.splitlines())
        delay = parser.crawl_delay(self._config.user_agent)
        return RobotsRules(
            parser=parser,
            crawl_delay=float(delay) if delay is not None else None,
        )


class DomainRateLimiter:
    """Spaces request start times per host using a configurable minimum gap."""

    def __init__(self, minimum_delay: float) -> None:
        self._minimum_delay = minimum_delay
        self._next_allowed: dict[str, float] = {}
        self._locks: defaultdict[str, asyncio.Lock] = defaultdict(asyncio.Lock)

    async def wait(self, host: str, robots_delay: float | None) -> None:
        interval = max(self._minimum_delay, robots_delay or 0.0)
        if interval <= 0:
            return

        loop = asyncio.get_running_loop()
        async with self._locks[host]:
            now = loop.time()
            scheduled = max(now, self._next_allowed.get(host, now))
            self._next_allowed[host] = scheduled + interval

        sleep_for = scheduled - now
        if sleep_for > 0:
            await asyncio.sleep(sleep_for)


class PermanentFetchError(Exception):
    """A failure that should not be retried."""


class RetryableFetchError(Exception):
    """A transient failure that may succeed after backoff."""

    def __init__(self, message: str, retry_after: float | None = None) -> None:
        super().__init__(message)
        self.retry_after = retry_after


class RobotsDeniedError(Exception):
    """robots.txt disallows this URL for the configured user agent."""


class NonHtmlResponseError(Exception):
    """The response succeeded but is not an HTML document."""


@dataclass(slots=True)
class RawResponse:
    status_code: int
    headers: httpx.Headers
    text: str | None


@dataclass(frozen=True, slots=True)
class FetchedPage:
    requested_url: str
    url: str
    status_code: int
    content_type: str | None
    text: str


def _media_type(content_type: str | None) -> str:
    return content_type.split(";", 1)[0].strip().lower() if content_type else ""


def _decode_bytes(data: bytes, encoding: str | None) -> str:
    for candidate in (encoding, "utf-8"):
        if not candidate:
            continue
        try:
            return data.decode(candidate, errors="replace")
        except LookupError:
            continue
    return data.decode("utf-8", errors="replace")


def _retry_after_seconds(value: str | None) -> float | None:
    if not value:
        return None
    try:
        return max(0.0, float(value))
    except ValueError:
        pass

    try:
        retry_at = parsedate_to_datetime(value)
    except (TypeError, ValueError, OverflowError):
        return None
    if retry_at.tzinfo is None:
        retry_at = retry_at.replace(tzinfo=timezone.utc)
    return max(0.0, (retry_at - datetime.now(timezone.utc)).total_seconds())


class Crawler:
    """Breadth-first crawler with concurrency, politeness, and resumability."""

    def __init__(
        self,
        config: CrawlConfig,
        storage: Storage,
        stop_event: asyncio.Event | None = None,
    ) -> None:
        self.config = config
        self.storage = storage
        self.stats = CrawlStats()
        self.stop_event = stop_event or asyncio.Event()

        self._client: httpx.AsyncClient | None = None
        self._robots: RobotsManager | None = None
        self._rate_limiter = DomainRateLimiter(config.delay)
        self._global_semaphore = asyncio.Semaphore(config.concurrency)
        self._domain_semaphores: dict[str, asyncio.Semaphore] = {}

        self._visited: set[str] = set()
        self._completed: set[str] = set()
        self._levels: dict[int, deque[FrontierItem]] = {}
        self.pages_completed = 0
        self._finished = False
        self._pages_at_checkpoint = 0

    async def run(self) -> CrawlStats:
        """Open resources, crawl the frontier, and persist a final checkpoint."""
        await self.storage.open()
        try:
            async with httpx.AsyncClient(
                headers={
                    "User-Agent": self.config.user_agent,
                    "Accept": (
                        "text/html,application/xhtml+xml;q=0.9,"
                        "application/xml;q=0.8,*/*;q=0.1"
                    ),
                },
                timeout=httpx.Timeout(self.config.timeout),
                follow_redirects=False,
                limits=httpx.Limits(
                    max_connections=self.config.concurrency + 2,
                    max_keepalive_connections=self.config.concurrency,
                ),
            ) as client:
                self._client = client
                self._robots = RobotsManager(client, self.config)

                self._initialize()
                if not self.config.resume:
                    self._checkpoint(finished=False)

                crawl_error: BaseException | None = None
                try:
                    await self._crawl()
                except BaseException as exc:
                    crawl_error = exc
                    raise
                finally:
                    self.stats.total_pages = self.pages_completed
                    try:
                        self._checkpoint(finished=self._finished)
                    except BaseException:
                        if crawl_error is None:
                            raise
                        logger.exception(
                            "Could not save checkpoint after a crawl failure"
                        )
        finally:
            await self.storage.close()

        return self.stats

    def _initialize(self) -> None:
        if self.config.resume:
            self._initialize_resume()
            return

        self._visited = set()
        self._completed = set()
        self._levels.clear()
        self.pages_completed = 0
        self._finished = False

        for seed in self.config.seeds:
            key = dedupe_url(seed)
            if key is None:
                continue
            self._visited.add(key)
            self._levels.setdefault(0, deque()).append(FrontierItem(seed, 0))

        logger.info(
            "Starting crawl of %s seed(s); allowed domains: %s",
            len(self.config.seeds),
            ", ".join(self.config.allowed_domains),
        )

    def _initialize_resume(self) -> None:
        state_path = self.config.state_path
        if not state_path.exists():
            raise FileNotFoundError(
                f"Cannot resume: checkpoint does not exist: {state_path}"
            )
        if not self.config.output.exists():
            raise FileNotFoundError(
                f"Cannot resume: JSONL output does not exist: {self.config.output}"
            )

        state = load_checkpoint(state_path)
        if state.get("version") != _STATE_VERSION:
            raise ValueError(
                f"Unsupported checkpoint version in {state_path}: "
                f"{state.get('version')!r}"
            )

        raw_finished = state.get("finished", False)
        if not isinstance(raw_finished, bool):
            raise ValueError(f"Invalid 'finished' value in checkpoint: {state_path}")

        raw_pages = state.get("pages_completed", 0)
        if (
            not isinstance(raw_pages, int)
            or isinstance(raw_pages, bool)
            or raw_pages < 0
        ):
            raise ValueError(
                f"Invalid 'pages_completed' value in checkpoint: {state_path}"
            )

        raw_visited = state.get("visited", [])
        if not isinstance(raw_visited, list) or not all(
            isinstance(url, str) for url in raw_visited
        ):
            raise ValueError(f"Invalid 'visited' value in checkpoint: {state_path}")

        completed_pages = load_completed_pages(self.config.output)
        self._completed = {
            key
            for page in completed_pages
            if (key := dedupe_url(page.url)) is not None
        }
        self.pages_completed = max(raw_pages, len(self._completed))
        self._visited = set()
        for raw_url in raw_visited:
            key = dedupe_url(raw_url)
            if key is not None:
                self._visited.add(key)
        self._visited.update(self._completed)
        self._levels = {}

        raw_pending = state.get("pending", [])
        if not isinstance(raw_pending, list):
            raise ValueError(f"Invalid 'pending' value in checkpoint: {state_path}")

        queued: set[str] = set()
        for entry in raw_pending:
            if not isinstance(entry, (list, tuple)) or len(entry) != 2:
                raise ValueError(f"Malformed pending entry in checkpoint: {entry!r}")
            raw_url, depth = entry
            if (
                not isinstance(raw_url, str)
                or not isinstance(depth, int)
                or isinstance(depth, bool)
            ):
                raise ValueError(f"Malformed pending entry in checkpoint: {entry!r}")

            url = normalize_url(raw_url)
            key = dedupe_url(url) if url is not None else None
            if (
                url is None
                or key is None
                or depth < 0
                or depth > self.config.max_depth
                or key in self._completed
                or key in queued
                or not url_is_allowed(url, self.config.allowed_domains)
            ):
                continue

            queued.add(key)
            self._visited.add(key)
            self._levels.setdefault(depth, deque()).append(FrontierItem(url, depth))

        self._finished = raw_finished
        if self._finished:
            logger.info(
                "Checkpoint is already complete; %s pages on disk", self.pages_completed
            )
            return

        recovered = 0
        for page in completed_pages:
            if page.depth is None or page.depth >= self.config.max_depth:
                continue
            for link in page.links:
                if self._enqueue(link, page.depth + 1):
                    recovered += 1

        logger.info(
            "Resuming with %s completed page(s), %s queued URL(s), "
            "and %s link(s) recovered from JSONL",
            self.pages_completed,
            sum(len(queue) for queue in self._levels.values()),
            recovered,
        )

    def _enqueue(self, raw_url: str, depth: int) -> bool:
        if depth < 0 or depth > self.config.max_depth:
            return False

        url = normalize_url(raw_url)
        key = dedupe_url(url) if url is not None else None
        if (
            url is None
            or key is None
            or key in self._visited
            or key in self._completed
            or not url_is_allowed(url, self.config.allowed_domains)
            or has_file_extension(url)
        ):
            return False

        self._visited.add(key)
        self._levels.setdefault(depth, deque()).append(FrontierItem(url, depth))
        self.stats.links_discovered += 1
        return True

    def _checkpoint(self, finished: bool) -> None:
        pending: list[list[object]] = []
        for depth in sorted(self._levels):
            for item in self._levels[depth]:
                pending.append([item.url, item.depth])

        state = {
            "version": _STATE_VERSION,
            "saved_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "finished": finished,
            "pages_completed": self.pages_completed,
            "visited": sorted(self._visited),
            "pending": pending,
            "seeds": list(self.config.seeds),
            "allowed_domains": list(self.config.allowed_domains),
            "output": str(self.config.output.resolve()),
        }
        save_checkpoint(self.config.state_path, state)
        self._pages_at_checkpoint = self.pages_completed
        logger.debug(
            "Checkpoint saved: %s page(s), %s queued URL(s)",
            self.pages_completed,
            len(pending),
        )

    async def _crawl(self) -> None:
        if self._finished:
            self.stats.finished = True
            self.stats.total_pages = self.pages_completed
            return

        interrupted = False
        limit_reached = False

        while self._levels:
            if self.stop_event.is_set():
                interrupted = True
                logger.warning("Stop requested; finishing the current batch")
                break

            if self.pages_completed >= self.config.max_pages:
                limit_reached = True
                logger.info("Reached max_pages limit (%s)", self.config.max_pages)
                break

            depth = min(self._levels)
            queue = self._levels[depth]
            if not queue:
                del self._levels[depth]
                continue

            capacity = min(
                self.config.concurrency,
                self.config.max_pages - self.pages_completed,
                len(queue),
            )
            batch = [queue.popleft() for _ in range(capacity)]
            if not queue:
                del self._levels[depth]

            results = await asyncio.gather(
                *(self._process(item) for item in batch),
                return_exceptions=True,
            )

            failed: list[FrontierItem] = []
            fatal_error: BaseException | None = None
            for item, result in zip(batch, results):
                if not isinstance(result, BaseException):
                    continue
                failed.append(item)
                if fatal_error is None:
                    fatal_error = result
                logger.error(
                    "Unexpected failure while processing %s: %s",
                    item.url,
                    result,
                    exc_info=(type(result), result, result.__traceback__),
                )

            if failed:
                queue = self._levels.setdefault(depth, deque())
                for item in reversed(failed):
                    queue.appendleft(item)

            if fatal_error is not None:
                raise fatal_error

            if (
                self.pages_completed - self._pages_at_checkpoint
                >= self.config.checkpoint_every
            ):
                self._checkpoint(finished=False)
                logger.info(
                    "Progress: %s page(s) saved, %s URL(s) queued",
                    self.pages_completed,
                    sum(len(queue) for queue in self._levels.values()),
                )

        self.stats.interrupted = interrupted
        self.stats.limit_reached = limit_reached
        self.stats.total_pages = self.pages_completed
        self._finished = not self._levels
        self.stats.finished = self._finished

        if interrupted:
            logger.warning(
                "Crawl interrupted at %s page(s). Rerun with --resume to continue.",
                self.pages_completed,
            )
        elif limit_reached:
            logger.info("Page limit reached at %s page(s)", self.pages_completed)
        elif self._finished:
            logger.info("Crawl complete: %s page(s) saved", self.pages_completed)

    async def _process(self, item: FrontierItem) -> None:
        item_key = dedupe_url(item.url)
        if item_key is None or item_key in self._completed:
            self.stats.duplicates_skipped += 1
            return

        try:
            fetched = await self._fetch_html(item.url)
        except RobotsDeniedError as exc:
            self.stats.robots_blocked += 1
            logger.debug("Blocked by robots.txt: %s", exc)
            return
        except NonHtmlResponseError as exc:
            self.stats.non_html_skipped += 1
            logger.debug("Skipping non-HTML URL %s: %s", item.url, exc)
            return
        except (PermanentFetchError, RetryableFetchError) as exc:
            self.stats.fetch_errors += 1
            logger.info("Fetch failed for %s: %s", item.url, exc)
            return
        except Exception as exc:
            self.stats.fetch_errors += 1
            logger.warning("Unexpected fetch failure for %s: %s", item.url, exc)
            return

        final_key = dedupe_url(fetched.url)
        if final_key is None:
            self.stats.fetch_errors += 1
            logger.info("Skipping unusable final URL: %s", fetched.url)
            return
        self._visited.add(final_key)
        if final_key in self._completed:
            self.stats.duplicates_skipped += 1
            logger.debug("Skipping duplicate redirect target: %s", fetched.url)
            return

        if not url_is_allowed(fetched.url, self.config.allowed_domains):
            self.stats.fetch_errors += 1
            logger.info("Skipping URL outside allowed domains: %s", fetched.url)
            return

        try:
            page = parse_page(
                fetched.text,
                fetched.url,
                max_text_chars=self.config.max_text_chars,
            )
        except Exception:
            self.stats.parse_errors += 1
            logger.exception("Could not parse HTML from %s", fetched.url)
            return

        record: PageRecord = {
            "requested_url": item.url,
            "url": fetched.url,
            "depth": item.depth,
            "status_code": fetched.status_code,
            "fetched_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "content_type": fetched.content_type,
            "title": page.title,
            "meta_description": page.meta_description,
            "headings": [
                {"level": heading.level, "text": heading.text}
                for heading in page.headings
            ],
            "text": page.text,
            "links": page.links,
        }

        # Claim the final URL before awaiting storage: concurrent redirects can
        # reach this point together with the same target.
        if final_key in self._completed:
            self.stats.duplicates_skipped += 1
            logger.debug("Skipping duplicate redirect target: %s", fetched.url)
            return

        self._completed.add(final_key)
        try:
            await self.storage.save_page(record)
        except BaseException:
            self._completed.discard(final_key)
            raise
        self._visited.add(final_key)
        self.pages_completed += 1
        self.stats.pages_saved += 1
        self.stats.total_pages = self.pages_completed

        if item.depth < self.config.max_depth:
            next_depth = item.depth + 1
            for link in page.links:
                self._enqueue(link, next_depth)

        logger.debug(
            "Saved %s (HTTP %s, %s link(s), depth %s)",
            fetched.url,
            fetched.status_code,
            len(page.links),
            item.depth,
        )

    async def _fetch_html(self, url: str) -> FetchedPage:
        last_error: RetryableFetchError | None = None

        for attempt in range(self.config.max_retries + 1):
            try:
                return await self._fetch_with_redirects(url)
            except RetryableFetchError as exc:
                last_error = exc
                if attempt >= self.config.max_retries:
                    break

                if (
                    exc.retry_after is not None
                    and exc.retry_after > self.config.backoff_max
                ):
                    raise PermanentFetchError(
                        f"Retry-After ({exc.retry_after:.0f}s) for {url} exceeds "
                        f"backoff_max ({self.config.backoff_max:.0f}s)"
                    ) from exc

                delay = self._retry_delay(attempt, exc.retry_after)
                self.stats.retries += 1
                logger.warning(
                    "Retry %s/%s for %s in %.2fs: %s",
                    attempt + 1,
                    self.config.max_retries,
                    url,
                    delay,
                    exc,
                )
                await asyncio.sleep(delay)

        detail = f": {last_error}" if last_error is not None else ""
        raise PermanentFetchError(
            f"Request failed after {self.config.max_retries + 1} attempt(s){detail}"
        )

    def _retry_delay(self, attempt: int, retry_after: float | None) -> float:
        base = self.config.backoff_base * (2**attempt)
        delay = base + random.uniform(0, base / 2) if base > 0 else 0.0
        if retry_after is not None:
            delay = max(delay, retry_after)
        return min(delay, self.config.backoff_max)

    async def _fetch_with_redirects(self, url: str) -> FetchedPage:
        current_url = url
        chain = {url}
        redirect_count = 0

        while True:
            response = await self._request_politely(current_url)

            if response.status_code in _REDIRECT_STATUSES:
                if redirect_count >= self.config.max_redirects:
                    raise PermanentFetchError(
                        f"Too many redirects (limit {self.config.max_redirects}) "
                        f"for {url}"
                    )

                location = response.headers.get("location")
                if not location:
                    raise PermanentFetchError(
                        f"HTTP {response.status_code} redirect without Location: "
                        f"{current_url}"
                    )

                target = normalize_url(location, current_url)
                if target is None:
                    raise PermanentFetchError(
                        f"Invalid redirect target {location!r} from {current_url}"
                    )
                if target in chain:
                    raise PermanentFetchError(
                        f"Redirect loop detected for {current_url} -> {target}"
                    )
                if not url_is_allowed(target, self.config.allowed_domains):
                    raise PermanentFetchError(
                        f"Redirect leaves allowed domains: {current_url} -> {target}"
                    )

                redirect_count += 1
                self.stats.redirects_followed += 1
                logger.debug(
                    "Redirect %s: %s -> %s",
                    response.status_code,
                    current_url,
                    target,
                )
                chain.add(target)
                current_url = target
                continue

            content_type = response.headers.get("content-type")
            if response.status_code in _RETRYABLE_STATUSES:
                raise RetryableFetchError(
                    f"HTTP {response.status_code} from {current_url}",
                    retry_after=_retry_after_seconds(
                        response.headers.get("retry-after")
                    ),
                )

            if not 200 <= response.status_code < 300:
                raise PermanentFetchError(
                    f"HTTP {response.status_code} from {current_url}"
                )

            if _media_type(content_type) not in _HTML_MEDIA_TYPES:
                raise NonHtmlResponseError(
                    f"unsupported content type {content_type or 'missing'!r}"
                )
            if response.text is None:
                raise PermanentFetchError(f"Missing response body from {current_url}")

            return FetchedPage(
                requested_url=url,
                url=current_url,
                status_code=response.status_code,
                content_type=content_type,
                text=response.text,
            )

    async def _request_politely(self, url: str) -> RawResponse:
        if self._client is None or self._robots is None:
            raise RuntimeError("Crawler HTTP client is not initialized")

        rules = await self._robots.rules_for(url)
        if not rules.allows(self.config.user_agent, url):
            raise RobotsDeniedError(f"robots.txt disallows {url}")

        parts = urlsplit(url)
        host = parts.hostname or parts.netloc
        await self._rate_limiter.wait(host, rules.crawl_delay)

        domain_semaphore = self._domain_semaphores.get(host)
        if domain_semaphore is None:
            domain_semaphore = asyncio.Semaphore(self.config.per_domain_concurrency)
            self._domain_semaphores[host] = domain_semaphore

        async with domain_semaphore:
            async with self._global_semaphore:
                return await self._http_get(url)

    async def _http_get(self, url: str) -> RawResponse:
        if self._client is None:
            raise RuntimeError("Crawler HTTP client is not initialized")

        self.stats.requests += 1
        try:
            async with self._client.stream(
                "GET", url, follow_redirects=False
            ) as response:
                status = response.status_code
                headers = response.headers
                content_type = headers.get("content-type")
                text: str | None = None

                if 200 <= status < 300 and _media_type(content_type) in _HTML_MEDIA_TYPES:
                    declared_length = headers.get("content-length")
                    if (
                        declared_length
                        and declared_length.isdigit()
                        and int(declared_length) > self.config.max_response_bytes
                    ):
                        raise PermanentFetchError(
                            f"Response exceeds {self.config.max_response_bytes} bytes: "
                            f"{url}"
                        )

                    body = bytearray()
                    async for chunk in response.aiter_bytes():
                        body.extend(chunk)
                        if len(body) > self.config.max_response_bytes:
                            raise PermanentFetchError(
                                f"Response exceeds {self.config.max_response_bytes} "
                                f"bytes: {url}"
                            )

                    text = _decode_bytes(bytes(body), response.charset_encoding)

                return RawResponse(
                    status_code=status,
                    headers=headers,
                    text=text,
                )
        except httpx.InvalidURL as exc:
            raise PermanentFetchError(f"Invalid URL {url}: {exc}") from exc
        except httpx.HTTPError as exc:
            raise RetryableFetchError(
                f"{type(exc).__name__} while fetching {url}: {exc}"
            ) from exc
