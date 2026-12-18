"""Persistence for crawl results and resumable checkpoints."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import sqlite3
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any, TextIO, TypedDict

logger = logging.getLogger(__name__)


class HeadingRecord(TypedDict):
    level: int
    text: str


class PageRecord(TypedDict):
    requested_url: str
    url: str
    depth: int
    status_code: int
    fetched_at: str
    content_type: str | None
    title: str | None
    meta_description: str | None
    headings: list[HeadingRecord]
    text: str
    links: list[str]


@dataclass(frozen=True, slots=True)
class CompletedPage:
    """The fields needed to replay a completed page while resuming."""

    url: str
    depth: int | None
    links: tuple[str, ...]


class Storage:
    """Writes JSON Lines results and, optionally, a normalized SQLite mirror."""

    def __init__(
        self,
        output_path: Path,
        sqlite_path: Path | None = None,
        *,
        append: bool = False,
    ) -> None:
        self.output_path = output_path
        self.sqlite_path = sqlite_path
        self.append = append
        self._jsonl: TextIO | None = None
        self._sqlite: sqlite3.Connection | None = None
        self._lock = asyncio.Lock()

    async def open(self) -> None:
        """Open output files, failing rather than silently overwriting data."""
        self.output_path.parent.mkdir(parents=True, exist_ok=True)
        if not self.append and self.output_path.exists():
            raise FileExistsError(
                f"Output already exists: {self.output_path}. "
                "Use --resume or choose a different --output."
            )

        if self.append and self.output_path.exists() and self.output_path.stat().st_size:
            with self.output_path.open("rb+") as existing:
                existing.seek(-1, os.SEEK_END)
                if existing.read(1) != b"\n":
                    existing.write(b"\n")

        self._jsonl = self.output_path.open(
            "a" if self.append else "x",
            encoding="utf-8",
            newline="\n",
        )

        if self.sqlite_path is not None:
            try:
                self._open_sqlite()
            except BaseException:
                self._jsonl.close()
                self._jsonl = None
                raise

    def _open_sqlite(self) -> None:
        assert self.sqlite_path is not None
        self.sqlite_path.parent.mkdir(parents=True, exist_ok=True)

        if not self.append and self.sqlite_path.exists():
            raise FileExistsError(
                f"SQLite database already exists: {self.sqlite_path}. "
                "Use --resume or choose a different --sqlite path."
            )

        connection = sqlite3.connect(self.sqlite_path, timeout=30.0)
        try:
            connection.execute("PRAGMA journal_mode=WAL")
            connection.execute("PRAGMA synchronous=NORMAL")
            connection.execute("PRAGMA foreign_keys=ON")
            connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS pages (
                    url TEXT PRIMARY KEY,
                    requested_url TEXT NOT NULL,
                    depth INTEGER NOT NULL,
                    status_code INTEGER NOT NULL,
                    fetched_at TEXT NOT NULL,
                    content_type TEXT,
                    title TEXT,
                    meta_description TEXT,
                    headings_json TEXT NOT NULL,
                    text TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS links (
                    source_url TEXT NOT NULL REFERENCES pages(url) ON DELETE CASCADE,
                    target_url TEXT NOT NULL,
                    PRIMARY KEY (source_url, target_url)
                );

                CREATE INDEX IF NOT EXISTS idx_links_target
                    ON links(target_url);
                """
            )
            connection.commit()
        except BaseException:
            connection.close()
            raise

        self._sqlite = connection

    async def save_page(self, record: PageRecord) -> None:
        """Persist a page to JSONL and SQLite as one logical operation."""
        if self._jsonl is None:
            raise RuntimeError("Storage is not open")

        async with self._lock:
            line = json.dumps(record, ensure_ascii=False, separators=(",", ":"))
            self._jsonl.write(f"{line}\n")
            self._jsonl.flush()

            if self._sqlite is not None:
                self._save_page_sqlite(record)

    def _save_page_sqlite(self, record: PageRecord) -> None:
        assert self._sqlite is not None
        headings_json = json.dumps(record["headings"], ensure_ascii=False)
        with self._sqlite:
            self._sqlite.execute(
                """
                INSERT INTO pages (
                    url, requested_url, depth, status_code, fetched_at,
                    content_type, title, meta_description, headings_json, text
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(url) DO UPDATE SET
                    requested_url = excluded.requested_url,
                    depth = excluded.depth,
                    status_code = excluded.status_code,
                    fetched_at = excluded.fetched_at,
                    content_type = excluded.content_type,
                    title = excluded.title,
                    meta_description = excluded.meta_description,
                    headings_json = excluded.headings_json,
                    text = excluded.text
                """,
                (
                    record["url"],
                    record["requested_url"],
                    record["depth"],
                    record["status_code"],
                    record["fetched_at"],
                    record["content_type"],
                    record["title"],
                    record["meta_description"],
                    headings_json,
                    record["text"],
                ),
            )
            self._sqlite.execute(
                "DELETE FROM links WHERE source_url = ?",
                (record["url"],),
            )
            self._sqlite.executemany(
                "INSERT OR IGNORE INTO links (source_url, target_url) VALUES (?, ?)",
                ((record["url"], target) for target in record["links"]),
            )

    async def close(self) -> None:
        """Flush and close all resources, leaving the crawl resumable."""
        if self._jsonl is not None:
            self._jsonl.flush()
            os.fsync(self._jsonl.fileno())
            self._jsonl.close()
            self._jsonl = None

        if self._sqlite is not None:
            try:
                self._sqlite.commit()
            finally:
                self._sqlite.close()
                self._sqlite = None


def load_completed_pages(path: Path) -> list[CompletedPage]:
    """Load completed pages from JSONL, tolerating a partial or malformed line."""
    completed: dict[str, CompletedPage] = {}

    with path.open("r", encoding="utf-8") as handle:
        for line_number, line in enumerate(handle, start=1):
            if not line.strip():
                continue
            try:
                record = json.loads(line)
            except json.JSONDecodeError:
                logger.warning(
                    "Skipping malformed JSONL line %s in %s", line_number, path
                )
                continue
            if not isinstance(record, dict):
                continue

            url = record.get("url")
            if not isinstance(url, str) or url in completed:
                continue

            depth = record.get("depth")
            raw_links = record.get("links")
            links = tuple(
                link for link in raw_links if isinstance(link, str)
            ) if isinstance(raw_links, list) else ()

            completed[url] = CompletedPage(
                url=url,
                depth=depth if isinstance(depth, int) and depth >= 0 else None,
                links=links,
            )

    return list(completed.values())


def save_checkpoint(path: Path, state: dict[str, Any]) -> None:
    """Atomically replace a JSON checkpoint so a crash cannot leave half a file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    file_descriptor, temporary_name = tempfile.mkstemp(
        prefix=f".{path.name}.", suffix=".tmp", dir=path.parent
    )
    temporary_path = Path(temporary_name)

    try:
        with os.fdopen(file_descriptor, "w", encoding="utf-8") as handle:
            json.dump(state, handle, ensure_ascii=False, sort_keys=True, indent=2)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary_path, path)
    except BaseException:
        temporary_path.unlink(missing_ok=True)
        raise


def load_checkpoint(path: Path) -> dict[str, Any]:
    """Load and minimally validate a JSON checkpoint."""
    try:
        with path.open("r", encoding="utf-8") as handle:
            state = json.load(handle)
    except json.JSONDecodeError as exc:
        raise ValueError(f"Checkpoint is not valid JSON: {path}") from exc

    if not isinstance(state, dict):
        raise ValueError(f"Checkpoint must contain a JSON object: {path}")
    return state
