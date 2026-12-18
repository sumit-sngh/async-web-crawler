"""Command-line interface for the asynchronous web crawler."""

from __future__ import annotations

import argparse
import asyncio
import logging
import signal
import sys
from pathlib import Path
from typing import Callable, Sequence

from config import DEFAULT_USER_AGENT, CrawlConfig
from crawler import CrawlStats, Crawler
from storage import Storage

logger = logging.getLogger("crawler")

_EPILOG = """examples:
  python main.py --seeds https://example.com --depth 2 --max-pages 200
  python main.py --seeds https://docs.example.com/guide/ --allowed-domains docs.example.com --concurrency 4 --delay 1 --output docs.jsonl --sqlite docs.sqlite3
  python main.py --seeds https://example.com --output crawl.jsonl --resume

Respect robots.txt, site terms, and applicable law. Use a User-Agent with
working contact information and keep request rates modest.
"""


class _HelpFormatter(argparse.ArgumentDefaultsHelpFormatter):
    """Suppress the useless "(default: ())" suffix for the domain list."""

    def _get_help_string(self, action: argparse.Action) -> str:
        if action.dest == "allowed_domains":
            return action.help or ""
        return super()._get_help_string(action)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Crawl HTML pages breadth-first with robots.txt-aware per-domain "
            "rate limiting, retries, JSONL/SQLite output, and resume support."
        ),
        formatter_class=_HelpFormatter,
        epilog=_EPILOG,
    )
    parser.add_argument(
        "--seeds",
        nargs="+",
        required=True,
        metavar="URL",
        help="One or more absolute HTTP(S) seed URLs",
    )
    parser.add_argument(
        "--allowed-domains",
        nargs="+",
        default=(),
        metavar="DOMAIN",
        help="Hosts to crawl, including their subdomains (default: seed hosts)",
    )
    parser.add_argument(
        "--depth",
        dest="max_depth",
        type=int,
        default=2,
        help="Maximum link depth from the seeds (0 crawls only seeds)",
    )
    parser.add_argument(
        "--max-pages",
        type=int,
        default=100,
        help="Maximum number of successfully saved HTML pages",
    )
    parser.add_argument(
        "--concurrency",
        type=int,
        default=8,
        help="Maximum concurrent HTTP requests across all domains",
    )
    parser.add_argument(
        "--per-domain-concurrency",
        type=int,
        default=2,
        help="Maximum concurrent HTTP requests to one domain",
    )
    parser.add_argument(
        "--delay",
        type=float,
        default=0.5,
        help=(
            "Minimum seconds between request starts to the same domain; "
            "robots.txt crawl-delay can require a longer wait"
        ),
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("crawl.jsonl"),
        help="JSON Lines output path",
    )
    parser.add_argument(
        "--sqlite",
        type=Path,
        default=None,
        help="Optional SQLite database path for pages and links",
    )
    parser.add_argument(
        "--resume",
        action="store_true",
        help="Continue from the checkpoint and append to an existing JSONL output",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=20.0,
        help="HTTP timeout in seconds",
    )
    parser.add_argument(
        "--max-retries",
        type=int,
        default=3,
        help="Retries after the first attempt for transient failures",
    )
    parser.add_argument(
        "--user-agent",
        default=DEFAULT_USER_AGENT,
        help="User-Agent sent with every request; include real contact information",
    )
    parser.add_argument(
        "--log-level",
        choices=("DEBUG", "INFO", "WARNING", "ERROR"),
        default="INFO",
        help="Logging verbosity",
    )
    return parser


def _configure_logging(level: str) -> None:
    logging.basicConfig(
        level=getattr(logging, level.upper()),
        format="%(asctime)s %(levelname)-8s %(name)s: %(message)s",
        datefmt="%H:%M:%S",
        stream=sys.stderr,
    )
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)


def _validate_startup_paths(config: CrawlConfig) -> None:
    if config.resume:
        if not config.state_path.is_file():
            raise ValueError(
                f"Cannot resume: checkpoint not found: {config.state_path}"
            )
        if not config.output.is_file():
            raise ValueError(
                f"Cannot resume: JSONL output not found: {config.output}"
            )
        if (
            config.sqlite_path is not None
            and config.sqlite_path.exists()
            and not config.sqlite_path.is_file()
        ):
            raise ValueError(f"SQLite path is not a file: {config.sqlite_path}")
        return

    if config.output.exists():
        raise ValueError(
            f"Output already exists: {config.output}. "
            "Use --resume to continue it, or choose a different --output."
        )
    if config.state_path.exists():
        raise ValueError(
            f"A crawl checkpoint already exists: {config.state_path}. "
            "Use --resume, or choose a different --output."
        )
    if config.sqlite_path is not None and config.sqlite_path.exists():
        raise ValueError(
            f"SQLite database already exists: {config.sqlite_path}. "
            "Use --resume, or choose a different --sqlite path."
        )


def _install_stop_handlers(stop_event: asyncio.Event) -> Callable[[], None]:
    """Stop gracefully after the current batch on SIGINT or SIGTERM."""
    loop = asyncio.get_running_loop()
    loop_handlers: list[signal.Signals] = []
    fallback_handlers: dict[signal.Signals, object] = {}

    def request_stop(signum: int, frame: object) -> None:
        loop.call_soon_threadsafe(stop_event.set)

    for handled_signal in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(handled_signal, stop_event.set)
            loop_handlers.append(handled_signal)
        except (NotImplementedError, RuntimeError):
            try:
                fallback_handlers[handled_signal] = signal.getsignal(handled_signal)
                signal.signal(handled_signal, request_stop)
            except (ValueError, OSError):
                logger.warning("Could not install handler for %s", handled_signal)

    def remove_handlers() -> None:
        for handled_signal in loop_handlers:
            loop.remove_signal_handler(handled_signal)
        for handled_signal, previous in fallback_handlers.items():
            signal.signal(handled_signal, previous)

    return remove_handlers


async def _run_crawl(config: CrawlConfig) -> CrawlStats:
    stop_event = asyncio.Event()
    remove_handlers = _install_stop_handlers(stop_event)
    try:
        storage = Storage(
            config.output,
            config.sqlite_path,
            append=config.resume,
        )
        crawler = Crawler(config, storage, stop_event)
        return await crawler.run()
    finally:
        remove_handlers()


def _log_summary(stats: CrawlStats, config: CrawlConfig) -> None:
    logger.info(
        "Summary: %s page(s) saved this run, %s total, %s request(s), "
        "%s retry(ies), %s redirect(s)",
        stats.pages_saved,
        stats.total_pages,
        stats.requests,
        stats.retries,
        stats.redirects_followed,
    )
    logger.info(
        "Skipped: %s robots-blocked, %s non-HTML, %s fetch error(s), "
        "%s parse error(s), %s duplicate(s)",
        stats.robots_blocked,
        stats.non_html_skipped,
        stats.fetch_errors,
        stats.parse_errors,
        stats.duplicates_skipped,
    )
    logger.info("JSONL output: %s", config.output)
    if config.sqlite_path is not None:
        logger.info("SQLite output: %s", config.sqlite_path)

    if stats.interrupted:
        logger.warning(
            "Crawl interrupted. Continue with the same command plus --resume."
        )
    elif stats.limit_reached:
        logger.info(
            "Page limit reached. The checkpoint was kept; raise --max-pages and "
            "rerun with --resume to continue."
        )
    elif stats.finished:
        logger.info("Crawl finished. Checkpoint: %s", config.state_path)


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    _configure_logging(args.log_level)

    try:
        config = CrawlConfig(
            seeds=tuple(args.seeds),
            allowed_domains=tuple(args.allowed_domains),
            max_depth=args.max_depth,
            max_pages=args.max_pages,
            concurrency=args.concurrency,
            per_domain_concurrency=args.per_domain_concurrency,
            delay=args.delay,
            timeout=args.timeout,
            max_retries=args.max_retries,
            output=args.output,
            sqlite_path=args.sqlite,
            user_agent=args.user_agent,
            resume=args.resume,
            log_level=args.log_level,
        )
        _validate_startup_paths(config)
    except ValueError as exc:
        parser.error(str(exc))

    try:
        stats = asyncio.run(_run_crawl(config))
    except FileNotFoundError as exc:
        logger.error("%s", exc)
        return 2
    except ValueError as exc:
        logger.error("%s", exc)
        return 2
    except KeyboardInterrupt:
        logger.warning("Interrupted before the crawler could save state.")
        return 130
    except Exception:
        logger.exception("Crawl failed")
        return 1

    _log_summary(stats, config)
    return 130 if stats.interrupted else 0


if __name__ == "__main__":
    raise SystemExit(main())
