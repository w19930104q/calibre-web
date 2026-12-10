# -*- coding: utf-8 -*-
"""Streaming duplicate-book detection and reversible merging.

This module is intentionally independent of Flask and SQLAlchemy.  It operates
directly on a Calibre ``metadata.db`` SQLite database so the detection path can
be benchmarked and tested without starting the whole web application.
"""

from __future__ import annotations

import base64
import hashlib
import json
import logging
import os
import re
import shutil
import sqlite3
import time
import unicodedata
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from difflib import SequenceMatcher
from typing import Any, Iterable, NamedTuple
from urllib.parse import quote


try:
    import fcntl
except ImportError:  # pragma: no cover - Windows runtime
    fcntl = None


log = logging.getLogger(__name__)

UNIT_SEPARATOR = "\x1f"
ARTICLES = {"the", "a", "an"}
DEFAULT_TITLE_REGEX = (
    r"^(A|The|An|Der|Die|Das|Den|Ein|Eine|Einen|Dem|Des|Einem|Eines|"
    r"Le|La|Les|L'|Un|Une|Du|Au|Aux)(\s+|(?<='))"
)
DEFAULT_PUBDATES = {"0101-01-01 00:00:00", "0101-01-01 00:00:00+00:00"}


class ScanCandidate(NamedTuple):
    id: int
    title: str
    authors: tuple[str, ...]
    formats: tuple[str, ...]
    has_cover: bool
    path: str
    completeness: int
    title_normalized: str
    author_key: str
    fingerprint: str


class DuplicateError(Exception):
    """Base class for duplicate detection and merge errors."""


class OperationNotFound(DuplicateError):
    """Raised when an undo operation id does not exist."""


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S+00:00")


def normalize_text(value: Any) -> str:
    """Normalize title/author text for comparison.

    The normalization is Unicode-aware but deliberately does not transliterate
    CJK text.  Case, combining accents, punctuation and whitespace differences
    are removed, which covers the common duplicate-entry variations.
    """
    if value is None:
        return ""
    if not isinstance(value, str):
        value = str(value)
    value = unicodedata.normalize("NFKD", value)
    value = "".join(ch for ch in value if not unicodedata.combining(ch))
    value = value.casefold().replace("_", " ")
    value = re.sub(r"[^\w\s]", " ", value, flags=re.UNICODE)
    value = re.sub(r"\s+", " ", value).strip()
    return value


def tokenize(value: Any) -> list[str]:
    return [token for token in normalize_text(value).split(" ") if token]


def canonical_person(name: Any) -> str:
    """Return a stable person key for ``Last, First`` and ``First Last``."""
    text = str(name or "").strip()
    if "," in text:
        last, first = text.split(",", 1)
        tokens = tokenize(first) + tokenize(last)
    else:
        tokens = tokenize(text)
    return " ".join(tokens)


def text_similarity(left: str, right: str) -> float:
    if not left and not right:
        return 1.0
    return SequenceMatcher(None, left or "", right or "").ratio()


def safe_filename(value: Any, chars: int = 96) -> str:
    text = str(value or "Unknown")
    text = text.rstrip(".") or "Unknown"
    text = text.replace("/", "_").replace("\\", "_").replace(":", "_")
    text = re.sub(r'[*+:"<>?|]+', "_", text)
    text = re.sub(r"\s+", " ", text).strip()
    encoded = text.encode("utf-8", errors="ignore")[:chars]
    return encoded.decode("utf-8", errors="ignore").strip() or "Unknown"


def _quote_identifier(name: str) -> str:
    return '"' + str(name).replace('"', '""') + '"'


def _json_default(value: Any) -> Any:
    if isinstance(value, bytes):
        return {"__base64__": base64.b64encode(value).decode("ascii")}
    if isinstance(value, (datetime,)):
        return value.isoformat()
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return str(value)


def _decode_json_value(value: Any) -> Any:
    if isinstance(value, dict) and set(value.keys()) == {"__base64__"}:
        return base64.b64decode(value["__base64__"].encode("ascii"))
    if isinstance(value, list):
        return [_decode_json_value(item) for item in value]
    if isinstance(value, dict):
        return {key: _decode_json_value(item) for key, item in value.items()}
    return value


def _default_title_sort(title: str) -> str:
    pattern = re.compile(DEFAULT_TITLE_REGEX, re.IGNORECASE)
    match = pattern.search(title or "")
    if match:
        prefix = match.group(1)
        title = title[len(prefix):] + ", " + prefix
    return re.sub(r"\s+", " ", title).strip()


class DuplicateLibraryService:
    """Scan a Calibre library and perform reversible duplicate merges."""

    def __init__(
        self,
        db_path: str,
        backup_dir: str | None = None,
        book_root: str | None = None,
        app_db_path: str | None = None,
    ) -> None:
        self.db_path = os.path.abspath(os.fspath(db_path))
        self.db_dir = os.path.dirname(self.db_path)
        self.book_root = os.path.abspath(book_root or self.db_dir)
        self.backup_dir = os.path.abspath(backup_dir or os.path.join(self.db_dir, ".duplicate-backups"))
        self.app_db_path = os.path.abspath(app_db_path) if app_db_path else None

    # ------------------------------------------------------------------
    # Connection and storage helpers
    # ------------------------------------------------------------------

    def _connect(self, path: str | None = None, read_only: bool = False) -> sqlite3.Connection:
        target = path or self.db_path
        if not os.path.isfile(target):
            raise DuplicateError(f"Calibre database does not exist: {target}")
        if read_only:
            uri = "file:" + quote(os.path.abspath(target), safe="/") + "?mode=ro"
            conn = sqlite3.connect(uri, uri=True, timeout=10, check_same_thread=False)
            conn.execute("PRAGMA query_only=ON")
            conn.execute("PRAGMA cache_size=-16384")  # about 16 MiB page cache
            conn.execute("PRAGMA mmap_size=0")
        else:
            conn = sqlite3.connect(target, timeout=30, check_same_thread=False)
            conn.execute("PRAGMA busy_timeout=30000")
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys=OFF")
        # Calibre's schema triggers call these application-defined functions.
        conn.create_function("uuid4", 0, lambda: str(uuid.uuid4()))
        conn.create_function("title_sort", 1, _default_title_sort)
        return conn

    @contextmanager
    def _operation_lock(self):
        os.makedirs(self.backup_dir, exist_ok=True)
        lock_path = os.path.join(self.backup_dir, "operations.lock")
        with open(lock_path, "a+", encoding="utf-8") as lock_file:
            if fcntl is not None:
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
            try:
                yield
            finally:
                if fcntl is not None:
                    fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)

    @staticmethod
    def _write_json_atomic(path: str, payload: dict[str, Any]) -> None:
        directory = os.path.dirname(path)
        os.makedirs(directory, exist_ok=True)
        tmp_path = f"{path}.tmp-{uuid.uuid4().hex}"
        try:
            with open(tmp_path, "w", encoding="utf-8") as handle:
                json.dump(payload, handle, ensure_ascii=False, indent=2, default=_json_default)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp_path, path)
        finally:
            if os.path.exists(tmp_path):
                os.unlink(tmp_path)

    @staticmethod
    def _read_json(path: str) -> dict[str, Any]:
        with open(path, "r", encoding="utf-8") as handle:
            return _decode_json_value(json.load(handle))

    def _backup_database_file(self, source_path: str, destination_path: str) -> None:
        if not os.path.isfile(source_path):
            return
        os.makedirs(os.path.dirname(destination_path), exist_ok=True)
        source = self._connect(source_path, read_only=True)
        destination = sqlite3.connect(destination_path)
        try:
            source.backup(destination)
        finally:
            destination.close()
            source.close()

    # ------------------------------------------------------------------
    # Detection
    # ------------------------------------------------------------------

    def scan(
        self,
        page: int | None = 1,
        per_page: int | None = 20,
        query: str = "",
    ) -> dict[str, Any]:
        """Scan the library and return suspected duplicate groups.

        The scan streams rows in batches and keeps compact named tuples.
        Grouping uses Unicode-normalized title and author fingerprints, so case,
        punctuation, spacing and common name ordering differences do not create
        false misses.  Detailed metadata is loaded only when a comparison is
        requested.
        """
        started = time.perf_counter()
        groups_by_fingerprint: dict[str, list[ScanCandidate]] = {}
        book_count = 0
        conn = self._connect(read_only=True)
        try:
            cursor = conn.execute(
                """
                SELECT b.id, b.title, b.sort, b.author_sort, b.path,
                       b.has_cover, b.uuid,
                       (
                            SELECT GROUP_CONCAT(a.name, CHAR(31))
                            FROM books_authors_link AS l
                            JOIN authors AS a ON a.id = l.author
                            WHERE l.book = b.id
                       ) AS author_names,
                       (
                            SELECT GROUP_CONCAT(d.format, CHAR(31))
                            FROM data AS d
                            WHERE d.book = b.id
                       ) AS formats
                FROM books AS b
                ORDER BY b.id
                """
            )
            while True:
                batch = cursor.fetchmany(1000)
                if not batch:
                    break
                for row in batch:
                    book_count += 1
                    author_names = tuple(
                        name for name in (row["author_names"] or "").split(UNIT_SEPARATOR) if name
                    )
                    formats = tuple(
                        fmt for fmt in (row["formats"] or "").split(UNIT_SEPARATOR) if fmt
                    )
                    title_normalized = normalize_text(row["title"])
                    title_tokens = tokenize(title_normalized)
                    title_key = " ".join(
                        sorted(token for token in title_tokens if token not in ARTICLES)
                    )
                    canonical_authors = sorted(
                        {canonical_person(name) for name in author_names if name}
                    )
                    author_key = " & ".join(canonical_authors)
                    fingerprint_source = title_key + "\x00" + author_key
                    fingerprint = hashlib.sha1(fingerprint_source.encode("utf-8")).hexdigest()[:16]
                    completeness = (
                        min(len(title_normalized), 200)
                        + sum(min(len(canonical_person(name)), 100) for name in author_names)
                        + len(formats) * 25
                        + (40 if row["has_cover"] else 0)
                        + (10 if row["sort"] else 0)
                        + (10 if row["author_sort"] else 0)
                        + (15 if row["uuid"] else 0)
                    )
                    candidate = ScanCandidate(
                        id=int(row["id"]),
                        title=row["title"] or "Unknown",
                        authors=author_names,
                        formats=formats,
                        has_cover=bool(row["has_cover"]),
                        path=row["path"] or "",
                        completeness=completeness,
                        title_normalized=title_normalized,
                        author_key=author_key,
                        fingerprint=fingerprint,
                    )
                    groups_by_fingerprint.setdefault(fingerprint, []).append(candidate)
        finally:
            conn.close()

        groups: list[dict[str, Any]] = []
        for fingerprint, members in groups_by_fingerprint.items():
            if len(members) < 2:
                continue
            ordered_members = sorted(members, key=lambda item: (-item.completeness, item.id))
            primary = ordered_members[0]
            book_ids = sorted(item.id for item in members)
            group_id = "dup_" + hashlib.sha1(",".join(map(str, book_ids)).encode("ascii")).hexdigest()[:16]
            title_variants_equal = len({item.title_normalized for item in members}) == 1
            author_keys_equal = len({item.author_key for item in members}) == 1
            match_type = "exact" if title_variants_equal and author_keys_equal else "normalized"
            title_scores = [
                text_similarity(primary.title_normalized, item.title_normalized)
                for item in members
            ]
            author_scores = [
                text_similarity(primary.author_key, item.author_key) for item in members
            ]
            confidence = round(min(min(title_scores), min(author_scores)), 3)
            groups.append(
                {
                    "id": group_id,
                    "fingerprint": fingerprint,
                    "title": primary.title,
                    "authors": list(primary.authors),
                    "primary_id": primary.id,
                    "book_ids": book_ids,
                    "count": len(book_ids),
                    "match_type": match_type,
                    "confidence": confidence,
                    "formats": sorted({fmt for item in members for fmt in item.formats}),
                    "books": [self._public_candidate(item) for item in ordered_members],
                }
            )
        groups_by_fingerprint.clear()

        groups.sort(key=lambda group: (-group["count"], group["title"].casefold(), group["id"]))

        if query:
            needle = normalize_text(query)
            groups = [
                group
                for group in groups
                if needle in normalize_text(group["title"])
                or needle in normalize_text(" ".join(group["authors"]))
            ]

        total_groups = len(groups)
        total_duplicate_books = sum(group["count"] for group in groups)
        if page is None or per_page is None:
            page_groups = groups
            page_number = 1
            page_size = total_groups
        else:
            page_number = max(1, int(page))
            page_size = max(1, min(int(per_page), 500))
            start = (page_number - 1) * page_size
            page_groups = groups[start:start + page_size]

        return {
            "groups": page_groups,
            "all_groups": groups if page is None else None,
            "total_groups": total_groups,
            "total_duplicate_books": total_duplicate_books,
            "book_count": book_count,
            "page": page_number,
            "per_page": page_size,
            "pages": max(1, (total_groups + page_size - 1) // page_size) if page is not None else 1,
            "elapsed_ms": round((time.perf_counter() - started) * 1000, 2),
        }

    @staticmethod
    def _public_candidate(record: ScanCandidate | dict[str, Any]) -> dict[str, Any]:
        if isinstance(record, ScanCandidate):
            return {
                "id": record.id,
                "title": record.title,
                "authors": list(record.authors),
                "formats": list(record.formats),
                "has_cover": record.has_cover,
                "path": record.path,
                "completeness_score": record.completeness,
            }
        return {
            "id": record["id"],
            "title": record["title"],
            "authors": record["author_names"],
            "formats": record["formats"],
            "has_cover": record["has_cover"],
            "path": record["path"],
            "completeness_score": record["completeness"],
        }

    def find_groups(self, **kwargs: Any) -> list[dict[str, Any]]:
        kwargs.setdefault("page", None)
        kwargs.setdefault("per_page", None)
        return self.scan(**kwargs)["groups"]

    # ------------------------------------------------------------------
    # Detailed comparison
    # ------------------------------------------------------------------

    def get_comparison(self, book_ids: Iterable[int]) -> dict[str, Any]:
        ids = self._normalize_id_list(book_ids, minimum=1, maximum=500)
        conn = self._connect(read_only=True)
        try:
            books = [self._load_book_detail(conn, book_id) for book_id in ids]
        finally:
            conn.close()

        scored = []
        for book in books:
            score = (
                len(normalize_text(book.get("title")))
                + sum(len(canonical_person(author.get("name"))) for author in book.get("authors", []))
                + len(book.get("data", [])) * 25
                + (40 if book.get("has_cover") else 0)
                + len(book.get("tags", [])) * 5
                + len(book.get("identifiers", [])) * 5
                + (30 if book.get("comments") else 0)
                + sum(len(str(field.get("value") or "")) for field in book.get("custom_fields", []))
            )
            book["completeness_score"] = score
            scored.append((score, book["id"]))
        recommended_id = max(scored, key=lambda item: (item[0], -item[1]))[1]
        for book in books:
            book["recommended"] = book["id"] == recommended_id

        return {"book_ids": ids, "recommended_id": recommended_id, "books": books}

    def _load_book_detail(self, conn: sqlite3.Connection, book_id: int) -> dict[str, Any]:
        row = conn.execute("SELECT * FROM books WHERE id=?", (book_id,)).fetchone()
        if row is None:
            raise DuplicateError(f"Book {book_id} does not exist")
        book = {key: _json_default(value) if isinstance(value, bytes) else value for key, value in dict(row).items()}

        book["authors"] = [
            dict(item)
            for item in conn.execute(
                """
                SELECT a.id, a.name, a.sort, a.link
                FROM books_authors_link AS l
                JOIN authors AS a ON a.id = l.author
                WHERE l.book=? ORDER BY l.id
                """,
                (book_id,),
            ).fetchall()
        ]
        book["tags"] = [
            row["name"]
            for row in conn.execute(
                """
                SELECT t.name FROM books_tags_link AS l
                JOIN tags AS t ON t.id=l.tag WHERE l.book=? ORDER BY t.name
                """,
                (book_id,),
            ).fetchall()
        ]
        book["series"] = [
            {"id": row["id"], "name": row["name"], "sort": row["sort"]}
            for row in conn.execute(
                """
                SELECT s.id, s.name, s.sort
                FROM books_series_link AS l
                JOIN series AS s ON s.id=l.series WHERE l.book=? ORDER BY s.name
                """,
                (book_id,),
            ).fetchall()
        ]
        book["languages"] = [
            {"code": row["lang_code"], "item_order": row["item_order"]}
            for row in conn.execute(
                """
                SELECT l.lang_code, l.item_order
                FROM books_languages_link AS l WHERE l.book=? ORDER BY l.item_order, l.lang_code
                """,
                (book_id,),
            ).fetchall()
        ]
        book["publishers"] = [
            row["name"]
            for row in conn.execute(
                """
                SELECT p.name FROM books_publishers_link AS l
                JOIN publishers AS p ON p.id=l.publisher WHERE l.book=?
                """,
                (book_id,),
            ).fetchall()
        ]
        book["ratings"] = [
            row["rating"]
            for row in conn.execute(
                """
                SELECT r.rating FROM books_ratings_link AS l
                JOIN ratings AS r ON r.id=l.rating WHERE l.book=? ORDER BY r.rating
                """,
                (book_id,),
            ).fetchall()
        ]
        book["identifiers"] = [
            {"id": row["id"], "type": row["type"], "val": row["val"]}
            for row in conn.execute(
                "SELECT id, type, val FROM identifiers WHERE book=? ORDER BY type, val",
                (book_id,),
            ).fetchall()
        ]
        comment = conn.execute("SELECT text FROM comments WHERE book=?", (book_id,)).fetchone()
        book["comments"] = comment["text"] if comment else ""
        book["data"] = [
            dict(row)
            for row in conn.execute(
                """
                SELECT id, format, uncompressed_size, name FROM data
                WHERE book=? ORDER BY format
                """,
                (book_id,),
            ).fetchall()
        ]
        book["custom_fields"] = self._load_custom_fields(conn, book_id)
        book["user_data"] = self._load_app_user_data(book_id)
        return book

    def _load_custom_fields(self, conn: sqlite3.Connection, book_id: int) -> list[dict[str, Any]]:
        fields: list[dict[str, Any]] = []
        try:
            columns = conn.execute(
                "SELECT id, label, name, datatype, is_multiple FROM custom_columns ORDER BY id"
            ).fetchall()
        except sqlite3.Error:
            return fields
        for column in columns:
            custom_id = int(column["id"])
            value_table = f"custom_column_{custom_id}"
            link_table = f"books_custom_column_{custom_id}_link"
            if not self._table_exists(conn, value_table):
                continue
            value: Any = None
            if self._has_column(conn, value_table, "book"):
                row = conn.execute(f'SELECT * FROM {_quote_identifier(value_table)} WHERE book=?', (book_id,)).fetchone()
                if row is not None and "value" in row.keys():
                    value = row["value"]
            elif self._table_exists(conn, link_table):
                link_columns = self._column_names(conn, link_table)
                value_column = "map_value" if "map_value" in link_columns else "value"
                if value_column not in link_columns or "value" not in self._column_names(conn, value_table):
                    continue
                rows = conn.execute(
                    f"""
                    SELECT v.value AS value
                    FROM {_quote_identifier(link_table)} AS l
                    JOIN {_quote_identifier(value_table)} AS v
                         ON v.id = l.{_quote_identifier(value_column)}
                    WHERE l.book=?
                    ORDER BY v.value
                    """,
                    (book_id,),
                ).fetchall()
                value = [row["value"] for row in rows]
            if value not in (None, "", []):
                fields.append(
                    {
                        "id": custom_id,
                        "label": column["label"],
                        "name": column["name"],
                        "datatype": column["datatype"],
                        "value": value,
                    }
                )
        return fields

    def _load_app_user_data(self, book_id: int) -> dict[str, Any]:
        if not self.app_db_path or not os.path.isfile(self.app_db_path):
            return {}
        try:
            conn = self._connect(self.app_db_path, read_only=True)
        except DuplicateError:
            return {}
        try:
            result: dict[str, Any] = {}
            if self._table_exists(conn, "book_read_link"):
                result["read_status"] = [
                    dict(row)
                    for row in conn.execute(
                        "SELECT user_id, read_status, last_modified FROM book_read_link WHERE book_id=?",
                        (book_id,),
                    ).fetchall()
                ]
            if self._table_exists(conn, "book_shelf_link"):
                result["shelves"] = [
                    dict(row)
                    for row in conn.execute(
                        """
                        SELECT l.shelf AS shelf_id, l."order" AS sort_order, l.date_added, s.name AS shelf_name
                        FROM book_shelf_link AS l
                        LEFT JOIN shelf AS s ON s.id=l.shelf
                        WHERE l.book_id=? ORDER BY s.name
                        """,
                        (book_id,),
                    ).fetchall()
                ]
            if self._table_exists(conn, "archived_book"):
                result["archived"] = [
                    dict(row)
                    for row in conn.execute(
                        "SELECT user_id, is_archived, last_modified FROM archived_book WHERE book_id=?",
                        (book_id,),
                    ).fetchall()
                ]
            return result
        except sqlite3.Error as exc:
            log.debug("Could not read application user data for book %s: %s", book_id, exc)
            return {}
        finally:
            conn.close()

    @staticmethod
    def _table_exists(conn: sqlite3.Connection, table: str) -> bool:
        row = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)
        ).fetchone()
        return row is not None

    @staticmethod
    def _column_names(conn: sqlite3.Connection, table: str) -> list[str]:
        return [row["name"] for row in conn.execute(f"PRAGMA table_info({_quote_identifier(table)})").fetchall()]

    @classmethod
    def _has_column(cls, conn: sqlite3.Connection, table: str, column: str) -> bool:
        return column in cls._column_names(conn, table)

    @staticmethod
    def _normalize_id_list(ids: Iterable[Any], minimum: int = 1, maximum: int = 500) -> list[int]:
        try:
            result = [int(item) for item in ids]
        except (TypeError, ValueError) as exc:
            raise DuplicateError("Book ids must be integers") from exc
        if len(result) < minimum or len(result) > maximum:
            raise DuplicateError(f"Expected between {minimum} and {maximum} book ids")
        return list(dict.fromkeys(result))

    def _validate_merge_inputs(self, keep_id: Any, source_ids: Iterable[Any]) -> tuple[int, list[int]]:
        try:
            keep = int(keep_id)
        except (TypeError, ValueError) as exc:
            raise DuplicateError("The retained book id must be an integer") from exc
        sources = self._normalize_id_list(source_ids, minimum=1, maximum=500)
        if keep in sources:
            raise DuplicateError("The retained book must not also be listed as a removed duplicate")
        return keep, sources

    # ------------------------------------------------------------------
    # Backup and restore
    # ------------------------------------------------------------------

    def _snapshot_database(self, conn: sqlite3.Connection, book_ids: list[int]) -> dict[str, Any]:
        tables: dict[str, Any] = {}
        placeholders = ",".join("?" for _ in book_ids)
        rows = conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
        ).fetchall()
        for table_row in rows:
            table = table_row["name"]
            columns = self._column_names(conn, table)
            book_column = "book" if "book" in columns else "book_id" if "book_id" in columns else None
            if not book_column:
                continue
            table_quoted = _quote_identifier(table)
            column_quoted = _quote_identifier(book_column)
            data_rows = conn.execute(
                f"SELECT * FROM {table_quoted} WHERE {column_quoted} IN ({placeholders})",
                book_ids,
            ).fetchall()
            tables[table] = {
                "book_column": book_column,
                "columns": columns,
                "rows": [dict(row) for row in data_rows],
            }
        if self._table_exists(conn, "books"):
            columns = self._column_names(conn, "books")
            data_rows = conn.execute(
                f"SELECT * FROM {_quote_identifier('books')} WHERE id IN ({placeholders})",
                book_ids,
            ).fetchall()
            tables["books"] = {
                "book_column": "id",
                "columns": columns,
                "rows": [dict(row) for row in data_rows],
            }
        return {"book_ids": book_ids, "tables": tables}

    def _restore_snapshot(self, conn: sqlite3.Connection, snapshot: dict[str, Any]) -> None:
        book_ids = snapshot.get("book_ids") or []
        conn.execute("BEGIN IMMEDIATE")
        try:
            placeholders = ",".join("?" for _ in book_ids) if book_ids else None
            table_items = list(snapshot.get("tables", {}).items())
            # Restore the parent book rows before trigger-protected child rows.
            table_items.sort(key=lambda item: 0 if item[0] == "books" else 1)
            for table, table_data in table_items:
                columns = table_data["columns"]
                book_column = table_data["book_column"]
                table_quoted = _quote_identifier(table)
                if placeholders:
                    conn.execute(
                        f"DELETE FROM {table_quoted} WHERE {_quote_identifier(book_column)} IN ({placeholders})",
                        book_ids,
                    )
                if table_data["rows"]:
                    column_sql = ", ".join(_quote_identifier(column) for column in columns)
                    value_sql = ", ".join("?" for _ in columns)
                    insert_sql = f"INSERT INTO {table_quoted} ({column_sql}) VALUES ({value_sql})"
                    for row in table_data["rows"]:
                        conn.execute(insert_sql, [row.get(column) for column in columns])

            # The books insert trigger regenerates sort/uuid; restore the exact
            # pre-merge values after all rows have been inserted.
            books_snapshot = snapshot.get("tables", {}).get("books")
            if books_snapshot:
                for row in books_snapshot["rows"]:
                    conn.execute(
                        "UPDATE books SET sort=?, uuid=? WHERE id=?",
                        (row.get("sort"), row.get("uuid"), row.get("id")),
                    )
            conn.commit()
        except Exception:
            conn.rollback()
            raise

    @staticmethod
    def _copy_file_with_backup(
        source_path: str,
        destination_path: str,
        operation_dir: str,
        manifest: dict[str, Any],
        kind: str,
    ) -> dict[str, Any]:
        if not os.path.isfile(source_path):
            raise DuplicateError(f"Source file is missing: {source_path}")
        os.makedirs(os.path.dirname(destination_path), exist_ok=True)
        entry: dict[str, Any] = {
            "kind": kind,
            "source_path": source_path,
            "destination_path": destination_path,
        }
        if os.path.exists(destination_path):
            replacement_dir = os.path.join(operation_dir, "replaced")
            os.makedirs(replacement_dir, exist_ok=True)
            replacement_path = os.path.join(
                replacement_dir,
                f"{len(manifest['copied_files']):04d}_{safe_filename(os.path.basename(destination_path), 80)}",
            )
            shutil.move(destination_path, replacement_path)
            entry["replacement_backup_path"] = replacement_path
        else:
            entry["created"] = True
        shutil.copy2(source_path, destination_path)
        manifest["copied_files"].append(entry)
        return entry

    @staticmethod
    def _rollback_file_changes(manifest: dict[str, Any]) -> None:
        for entry in reversed(manifest.get("copied_files", [])):
            destination = entry["destination_path"]
            replacement = entry.get("replacement_backup_path")
            try:
                if replacement and os.path.exists(replacement):
                    if os.path.exists(destination):
                        os.remove(destination)
                    os.makedirs(os.path.dirname(destination), exist_ok=True)
                    shutil.move(replacement, destination)
                elif entry.get("created") and os.path.exists(destination):
                    os.remove(destination)
            except OSError as exc:
                log.error("Could not roll back file %s: %s", destination, exc)

        for move in reversed(manifest.get("moved_directories", [])):
            original_path = move["source_path"]
            backup_path = move["backup_path"]
            try:
                if os.path.isdir(backup_path) and not os.path.exists(original_path):
                    os.makedirs(os.path.dirname(original_path), exist_ok=True)
                    shutil.move(backup_path, original_path)
            except OSError as exc:
                log.error("Could not restore directory %s: %s", original_path, exc)

    @staticmethod
    def _undo_file_changes(file_manifest: dict[str, Any]) -> None:
        # Removing newly copied target files and restoring replaced files is
        # the inverse of the copy phase.
        DuplicateLibraryService._rollback_file_changes(file_manifest)

    # ------------------------------------------------------------------
    # Merge
    # ------------------------------------------------------------------

    def merge(
        self,
        keep_id: Any,
        source_ids: Iterable[Any],
        operator: str = "web-user",
    ) -> dict[str, Any]:
        keep, sources = self._validate_merge_inputs(keep_id, source_ids)
        affected_ids = [keep] + sources
        operation_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%f") + "-" + uuid.uuid4().hex[:8]

        with self._operation_lock():
            operation_dir = os.path.join(self.backup_dir, "operations", operation_id)
            files_dir = os.path.join(operation_dir, "files")
            replaced_dir = os.path.join(operation_dir, "replaced")
            os.makedirs(files_dir, exist_ok=True)
            os.makedirs(replaced_dir, exist_ok=True)

            manifest: dict[str, Any] = {
                "operation_id": operation_id,
                "created_at": _now_iso(),
                "completed_at": None,
                "operator": str(operator or "unknown")[:120],
                "status": "preparing",
                "keep_id": keep,
                "source_ids": sources,
                "db_path": self.db_path,
                "book_root": self.book_root,
                "app_db_path": self.app_db_path,
                "backup_file": os.path.join(operation_dir, "backup.json"),
                "metadata_db_backup": os.path.join(operation_dir, "metadata.db.backup"),
                "files": {"copied_files": [], "moved_directories": []},
            }
            self._write_json_atomic(os.path.join(operation_dir, "operation.json"), manifest)

            try:
                self._backup_database_file(self.db_path, manifest["metadata_db_backup"])
                app_snapshot = None
                if self.app_db_path:
                    manifest["app_db_backup"] = os.path.join(operation_dir, "app.db.backup")
                    self._backup_database_file(self.app_db_path, manifest["app_db_backup"])
                    app_connection = self._connect(self.app_db_path, read_only=True)
                    try:
                        app_snapshot = self._snapshot_database(app_connection, affected_ids)
                    finally:
                        app_connection.close()

                connection = self._connect()
                file_manifest = manifest["files"]
                try:
                    connection.execute("BEGIN IMMEDIATE")
                    calibre_snapshot = self._snapshot_database(connection, affected_ids)
                    self._write_json_atomic(
                        manifest["backup_file"],
                        {
                            "version": 1,
                            "created_at": _now_iso(),
                            "calibre": calibre_snapshot,
                            "app": app_snapshot,
                        },
                    )
                    file_manifest = self._merge_calibre(
                        connection, keep, sources, operation_dir, file_manifest
                    )
                    connection.commit()
                except Exception:
                    connection.rollback()
                    self._rollback_file_changes(file_manifest)
                    raise
                finally:
                    connection.close()

                app_warning = None
                if self.app_db_path and app_snapshot is not None:
                    app_connection = self._connect(self.app_db_path)
                    try:
                        app_connection.execute("BEGIN IMMEDIATE")
                        self._merge_app_data(app_connection, keep, sources)
                        app_connection.commit()
                    except Exception as exc:
                        app_connection.rollback()
                        app_warning = str(exc)[:1000]
                        log.exception("Could not merge Calibre-Web user data for operation %s", operation_id)
                        try:
                            self._restore_snapshot(app_connection, app_snapshot)
                        except Exception:
                            log.exception("Could not restore application database snapshot")
                    finally:
                        app_connection.close()

                manifest["status"] = "committed"
                manifest["completed_at"] = _now_iso()
                manifest["files"] = file_manifest
                manifest["app_warning"] = app_warning
                manifest["summary"] = {
                    "kept_book_id": keep,
                    "removed_book_ids": sources,
                    "copied_files": len(file_manifest["copied_files"]),
                    "moved_directories": len(file_manifest["moved_directories"]),
                }
                self._write_json_atomic(os.path.join(operation_dir, "operation.json"), manifest)
                return manifest
            except Exception as exc:
                manifest["status"] = "failed"
                manifest["completed_at"] = _now_iso()
                manifest["error"] = str(exc)[:2000]
                try:
                    self._write_json_atomic(os.path.join(operation_dir, "operation.json"), manifest)
                except OSError:
                    pass
                raise DuplicateError(f"Duplicate merge failed: {exc}") from exc

    def _merge_calibre(
        self,
        conn: sqlite3.Connection,
        keep: int,
        sources: list[int],
        operation_dir: str,
        file_manifest: dict[str, Any],
    ) -> dict[str, Any]:
        placeholders = ",".join("?" for _ in [keep] + sources)
        book_rows = {
            row["id"]: row
            for row in conn.execute(
                f"SELECT * FROM books WHERE id IN ({placeholders})", [keep] + sources
            ).fetchall()
        }
        if keep not in book_rows or any(source not in book_rows for source in sources):
            raise DuplicateError("One or more selected books no longer exist")

        keep_row = book_rows[keep]
        source_rows = [book_rows[source] for source in sources]

        self._fill_book_fields(conn, keep, keep_row, source_rows)
        self._merge_authors(conn, keep, sources)
        self._merge_simple_links(conn, keep, sources)
        self._merge_comments(conn, keep, sources)
        self._merge_identifiers(conn, keep, sources)
        self._merge_custom_columns(conn, keep, sources)
        self._merge_plugin_data(conn, keep, sources)
        copy_plans = self._plan_data_and_covers(conn, keep, sources)

        self._delete_source_records(conn, sources)
        self._apply_file_changes(copy_plans, source_rows, operation_dir, file_manifest)
        conn.execute("INSERT OR IGNORE INTO metadata_dirtied(book) VALUES (?)", (keep,))
        return file_manifest

    @staticmethod
    def _is_blank(value: Any) -> bool:
        return value is None or (isinstance(value, str) and not value.strip())

    def _fill_book_fields(
        self,
        conn: sqlite3.Connection,
        keep: int,
        keep_row: sqlite3.Row,
        source_rows: list[sqlite3.Row],
    ) -> None:
        updates: dict[str, Any] = {}
        for column in ("sort", "author_sort", "uuid"):
            if self._is_blank(keep_row[column]):
                for source in source_rows:
                    if not self._is_blank(source[column]):
                        updates[column] = source[column]
                        break

        pubdate = keep_row["pubdate"]
        if self._is_blank(pubdate) or str(pubdate).startswith("0101-01-01"):
            for source in source_rows:
                candidate = source["pubdate"]
                if not self._is_blank(candidate) and not str(candidate).startswith("0101-01-01"):
                    updates["pubdate"] = candidate
                    break

        try:
            keep_index = float(keep_row["series_index"] or 1.0)
        except (TypeError, ValueError):
            keep_index = 1.0
        if keep_index == 1.0:
            for source in source_rows:
                try:
                    source_index = float(source["series_index"] or 1.0)
                except (TypeError, ValueError):
                    continue
                if source_index != 1.0:
                    updates["series_index"] = source["series_index"]
                    break

        if not keep_row["has_cover"] and any(source["has_cover"] for source in source_rows):
            updates["has_cover"] = 1
        updates["last_modified"] = _now_iso()

        set_sql = ", ".join(f"{_quote_identifier(column)}=?" for column in updates)
        conn.execute(
            f"UPDATE books SET {set_sql} WHERE id=?",
            list(updates.values()) + [keep],
        )

    def _merge_authors(self, conn: sqlite3.Connection, keep: int, sources: list[int]) -> None:
        target_authors = conn.execute(
            """
            SELECT a.id, a.name FROM books_authors_link AS l
            JOIN authors AS a ON a.id=l.author
            WHERE l.book=? ORDER BY l.id
            """,
            (keep,),
        ).fetchall()
        target_keys = {canonical_person(row["name"]) for row in target_authors}
        for source_id in sources:
            authors = conn.execute(
                """
                SELECT a.id, a.name FROM books_authors_link AS l
                JOIN authors AS a ON a.id=l.author
                WHERE l.book=? ORDER BY l.id
                """,
                (source_id,),
            ).fetchall()
            for author in authors:
                key = canonical_person(author["name"])
                if key in target_keys:
                    continue
                conn.execute(
                    "INSERT OR IGNORE INTO books_authors_link(book, author) VALUES (?, ?)",
                    (keep, author["id"]),
                )
                target_keys.add(key)

    def _merge_simple_links(self, conn: sqlite3.Connection, keep: int, sources: list[int]) -> None:
        specifications = [
            ("books_tags_link", "tag", None),
            ("books_languages_link", "lang_code", "item_order"),
            ("books_series_link", "series", None),
            ("books_publishers_link", "publisher", None),
            ("books_ratings_link", "rating", None),
        ]
        for link_table, child_column, order_column in specifications:
            if not self._table_exists(conn, link_table):
                continue
            columns = self._column_names(conn, link_table)
            order_column = order_column if order_column in columns else None
            for source_id in sources:
                rows = conn.execute(
                    f"SELECT * FROM {_quote_identifier(link_table)} WHERE book=?", (source_id,)
                ).fetchall()
                for row in rows:
                    child_id = row[child_column]
                    if order_column:
                        conn.execute(
                            f"""
                            INSERT OR IGNORE INTO {_quote_identifier(link_table)}
                                (book, {_quote_identifier(child_column)}, {_quote_identifier(order_column)})
                            VALUES (?, ?, ?)
                            """,
                            (keep, child_id, row[order_column]),
                        )
                    else:
                        conn.execute(
                            f"""
                            INSERT OR IGNORE INTO {_quote_identifier(link_table)}
                                (book, {_quote_identifier(child_column)})
                            VALUES (?, ?)
                            """,
                            (keep, child_id),
                        )

    def _merge_comments(self, conn: sqlite3.Connection, keep: int, sources: list[int]) -> None:
        target = conn.execute("SELECT text FROM comments WHERE book=?", (keep,)).fetchone()
        target_text = (target["text"] if target else "") or ""
        merged_parts = [target_text] if target_text.strip() else []
        for source_id in sources:
            source = conn.execute("SELECT text FROM comments WHERE book=?", (source_id,)).fetchone()
            if source and source["text"] and source["text"].strip() != target_text.strip():
                merged_parts.append(f"[Merged from duplicate book #{source_id}]\n{source['text'].strip()}")
        if len(merged_parts) > 1:
            merged_text = "\n\n---\n\n".join(part for part in merged_parts if part.strip())
            if target:
                conn.execute("UPDATE comments SET text=? WHERE book=?", (merged_text, keep))
            else:
                conn.execute("INSERT INTO comments(book, text) VALUES (?, ?)", (keep, merged_text))

    def _merge_identifiers(self, conn: sqlite3.Connection, keep: int, sources: list[int]) -> None:
        target_types = {
            row["type"].lower()
            for row in conn.execute("SELECT type FROM identifiers WHERE book=?", (keep,)).fetchall()
        }
        for source_id in sources:
            identifiers = conn.execute(
                "SELECT type, val FROM identifiers WHERE book=?", (source_id,)
            ).fetchall()
            for identifier in identifiers:
                if identifier["type"].lower() in target_types:
                    continue
                conn.execute(
                    "INSERT INTO identifiers(book, type, val) VALUES (?, ?, ?)",
                    (keep, identifier["type"], identifier["val"]),
                )
                target_types.add(identifier["type"].lower())

    def _merge_custom_columns(self, conn: sqlite3.Connection, keep: int, sources: list[int]) -> None:
        try:
            custom_columns = conn.execute(
                "SELECT id, datatype, is_multiple FROM custom_columns WHERE mark_for_delete=0"
            ).fetchall()
        except sqlite3.Error:
            return
        for custom in custom_columns:
            custom_id = int(custom["id"])
            value_table = f"custom_column_{custom_id}"
            link_table = f"books_custom_column_{custom_id}_link"
            if not self._table_exists(conn, value_table):
                continue
            value_columns = self._column_names(conn, value_table)

            if "book" in value_columns and "value" in value_columns:
                target_row = conn.execute(
                    f"SELECT value FROM {_quote_identifier(value_table)} WHERE book=?", (keep,)
                ).fetchone()
                for source_id in sources:
                    source_row = conn.execute(
                        f"SELECT value FROM {_quote_identifier(value_table)} WHERE book=?", (source_id,)
                    ).fetchone()
                    if not source_row or source_row["value"] in (None, ""):
                        continue
                    if target_row and target_row["value"] not in (None, ""):
                        continue
                    conn.execute(
                        f"INSERT INTO {_quote_identifier(value_table)} (book, value) VALUES (?, ?)",
                        (keep, source_row["value"]),
                    )
                    target_row = {"value": source_row["value"]}
                continue

            if not self._table_exists(conn, link_table):
                continue
            link_columns = self._column_names(conn, link_table)
            value_column = "map_value" if "map_value" in link_columns else "value"
            if value_column not in link_columns:
                continue
            existing = {
                row[value_column]
                for row in conn.execute(
                    f"SELECT {_quote_identifier(value_column)} AS value FROM {_quote_identifier(link_table)} WHERE book=?",
                    (keep,),
                ).fetchall()
            }
            for source_id in sources:
                links = conn.execute(
                    f"SELECT * FROM {_quote_identifier(link_table)} WHERE book=?", (source_id,)
                ).fetchall()
                for link in links:
                    value_id = link[value_column]
                    if value_id in existing:
                        continue
                    columns = ["book", value_column]
                    values: list[Any] = [keep, value_id]
                    if "extra" in link_columns and "extra" in link.keys():
                        columns.append("extra")
                        values.append(link["extra"])
                    column_sql = ", ".join(_quote_identifier(column) for column in columns)
                    value_sql = ", ".join("?" for _ in columns)
                    conn.execute(
                        f"INSERT INTO {_quote_identifier(link_table)} ({column_sql}) VALUES ({value_sql})",
                        values,
                    )
                    existing.add(value_id)

    def _merge_plugin_data(self, conn: sqlite3.Connection, keep: int, sources: list[int]) -> None:
        if not self._table_exists(conn, "books_plugin_data"):
            return
        for source_id in sources:
            rows = conn.execute(
                "SELECT name, val FROM books_plugin_data WHERE book=?", (source_id,)
            ).fetchall()
            for row in rows:
                conn.execute(
                    "INSERT OR IGNORE INTO books_plugin_data(book, name, val) VALUES (?, ?, ?)",
                    (keep, row["name"], row["val"]),
                )

    def _plan_data_and_covers(
        self, conn: sqlite3.Connection, keep: int, sources: list[int]
    ) -> list[dict[str, Any]]:
        target_book = conn.execute("SELECT title, path FROM books WHERE id=?", (keep,)).fetchone()
        target_authors = conn.execute(
            """
            SELECT a.name FROM books_authors_link AS l
            JOIN authors AS a ON a.id=l.author
            WHERE l.book=? ORDER BY l.id LIMIT 1
            """,
            (keep,),
        ).fetchone()
        author_name = target_authors["name"] if target_authors else "Unknown"
        stem = safe_filename(target_book["title"], 96) + " - " + safe_filename(author_name, 96)
        target_directory = os.path.join(self.book_root, target_book["path"] or "")

        target_formats = {
            row["format"].lower() for row in conn.execute("SELECT format FROM data WHERE book=?", (keep,))
        }
        plans: list[dict[str, Any]] = []
        for source_id in sources:
            source_book = conn.execute("SELECT path FROM books WHERE id=?", (source_id,)).fetchone()
            source_directory = os.path.join(self.book_root, source_book["path"] or "")
            data_rows = conn.execute(
                "SELECT id, format, uncompressed_size, name FROM data WHERE book=? ORDER BY id",
                (source_id,),
            ).fetchall()
            for data_row in data_rows:
                file_format = data_row["format"]
                if file_format.lower() in target_formats:
                    continue
                source_path = os.path.join(
                    source_directory, f'{data_row["name"]}.{file_format.lower()}'
                )
                destination_path = os.path.join(target_directory, f"{stem}.{file_format.lower()}")
                cursor = conn.execute(
                    "INSERT INTO data(book, format, uncompressed_size, name) VALUES (?, ?, ?, ?)",
                    (keep, file_format, data_row["uncompressed_size"], stem),
                )
                plans.append(
                    {
                        "kind": "book-format",
                        "data_id": cursor.lastrowid,
                        "source_book_id": source_id,
                        "source_path": source_path,
                        "destination_path": destination_path,
                        "format": file_format,
                    }
                )
                target_formats.add(file_format.lower())

        target_has_cover = conn.execute("SELECT has_cover FROM books WHERE id=?", (keep,)).fetchone()["has_cover"]
        if not target_has_cover:
            for source_id in sources:
                source_book = conn.execute("SELECT path FROM books WHERE id=?", (source_id,)).fetchone()
                cover_path = os.path.join(self.book_root, source_book["path"] or "", "cover.jpg")
                if os.path.isfile(cover_path):
                    plans.append(
                        {
                            "kind": "cover",
                            "source_book_id": source_id,
                            "source_path": cover_path,
                            "destination_path": os.path.join(target_directory, "cover.jpg"),
                            "format": "JPG",
                        }
                    )
                    break
        return plans

    def _apply_file_changes(
        self,
        copy_plans: list[dict[str, Any]],
        source_rows: list[sqlite3.Row],
        operation_dir: str,
        manifest: dict[str, Any],
    ) -> dict[str, Any]:
        for plan in copy_plans:
            self._copy_file_with_backup(
                plan["source_path"],
                plan["destination_path"],
                operation_dir,
                manifest,
                plan["kind"],
            )

        files_directory = os.path.join(operation_dir, "files")
        os.makedirs(files_directory, exist_ok=True)
        for source_row in source_rows:
            source_path = os.path.join(self.book_root, source_row["path"] or "")
            if not os.path.isdir(source_path):
                continue
            backup_path = os.path.join(files_directory, f"book_{source_row['id']}")
            if os.path.exists(backup_path):
                backup_path = os.path.join(files_directory, f"book_{source_row['id']}-{uuid.uuid4().hex[:8]}")
            shutil.move(source_path, backup_path)
            manifest["moved_directories"].append(
                {
                    "book_id": source_row["id"],
                    "source_path": source_path,
                    "backup_path": backup_path,
                }
            )
        return manifest

    def _delete_source_records(self, conn: sqlite3.Connection, sources: list[int]) -> None:
        placeholders = ",".join("?" for _ in sources)
        tables = conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
        ).fetchall()
        for table_row in tables:
            table = table_row["name"]
            columns = self._column_names(conn, table)
            book_column = "book" if "book" in columns else None
            if not book_column or table == "books":
                continue
            conn.execute(
                f"DELETE FROM {_quote_identifier(table)} WHERE {_quote_identifier(book_column)} IN ({placeholders})",
                sources,
            )
        conn.execute(f"DELETE FROM books WHERE id IN ({placeholders})", sources)

    def _merge_app_data(self, conn: sqlite3.Connection, keep: int, sources: list[int]) -> None:
        placeholders = ",".join("?" for _ in sources)

        if self._table_exists(conn, "book_shelf_link"):
            columns = self._column_names(conn, "book_shelf_link")
            for source_id in sources:
                rows = conn.execute("SELECT * FROM book_shelf_link WHERE book_id=?", (source_id,)).fetchall()
                for row in rows:
                    exists = conn.execute(
                        "SELECT 1 FROM book_shelf_link WHERE book_id=? AND shelf=?",
                        (keep, row["shelf"]),
                    ).fetchone()
                    if exists:
                        continue
                    data = {column: row[column] for column in columns if column != "id"}
                    data["book_id"] = keep
                    self._insert_row(conn, "book_shelf_link", data)
            conn.execute(f"DELETE FROM book_shelf_link WHERE book_id IN ({placeholders})", sources)

        if self._table_exists(conn, "book_read_link"):
            status_rank = {0: 0, 2: 1, 1: 2}
            for source_id in sources:
                rows = conn.execute("SELECT * FROM book_read_link WHERE book_id=?", (source_id,)).fetchall()
                for row in rows:
                    target = conn.execute(
                        "SELECT id, read_status FROM book_read_link WHERE book_id=? AND user_id=?",
                        (keep, row["user_id"]),
                    ).fetchone()
                    if target is None:
                        columns = self._column_names(conn, "book_read_link")
                        data = {column: row[column] for column in columns if column != "id"}
                        data["book_id"] = keep
                        self._insert_row(conn, "book_read_link", data)
                    elif status_rank.get(row["read_status"], 0) > status_rank.get(target["read_status"], 0):
                        conn.execute(
                            "UPDATE book_read_link SET read_status=?, last_modified=? WHERE id=?",
                            (row["read_status"], _now_iso(), target["id"]),
                        )
            conn.execute(f"DELETE FROM book_read_link WHERE book_id IN ({placeholders})", sources)

        if self._table_exists(conn, "archived_book"):
            for source_id in sources:
                rows = conn.execute("SELECT * FROM archived_book WHERE book_id=?", (source_id,)).fetchall()
                for row in rows:
                    target = conn.execute(
                        "SELECT id, is_archived FROM archived_book WHERE book_id=? AND user_id=?",
                        (keep, row["user_id"]),
                    ).fetchone()
                    if target is None:
                        columns = self._column_names(conn, "archived_book")
                        data = {column: row[column] for column in columns if column != "id"}
                        data["book_id"] = keep
                        self._insert_row(conn, "archived_book", data)
                    elif row["is_archived"] and not target["is_archived"]:
                        conn.execute(
                            "UPDATE archived_book SET is_archived=1, last_modified=? WHERE id=?",
                            (_now_iso(), target["id"]),
                        )
            conn.execute(f"DELETE FROM archived_book WHERE book_id IN ({placeholders})", sources)

        if self._table_exists(conn, "downloads"):
            for source_id in sources:
                rows = conn.execute("SELECT * FROM downloads WHERE book_id=?", (source_id,)).fetchall()
                for row in rows:
                    exists = conn.execute(
                        "SELECT 1 FROM downloads WHERE book_id=? AND user_id=?",
                        (keep, row["user_id"]),
                    ).fetchone()
                    if exists:
                        continue
                    columns = self._column_names(conn, "downloads")
                    data = {column: row[column] for column in columns if column != "id"}
                    data["book_id"] = keep
                    self._insert_row(conn, "downloads", data)
            conn.execute(f"DELETE FROM downloads WHERE book_id IN ({placeholders})", sources)

        if self._table_exists(conn, "kobo_synced_books"):
            conn.execute(f"DELETE FROM kobo_synced_books WHERE book_id IN ({placeholders})", sources)

        if self._table_exists(conn, "kobo_reading_state"):
            conn.execute(
                f"UPDATE kobo_reading_state SET book_id=? WHERE book_id IN ({placeholders})",
                [keep] + sources,
            )

    @staticmethod
    def _insert_row(conn: sqlite3.Connection, table: str, data: dict[str, Any]) -> None:
        columns = list(data.keys())
        column_sql = ", ".join(_quote_identifier(column) for column in columns)
        value_sql = ", ".join("?" for _ in columns)
        conn.execute(
            f"INSERT INTO {_quote_identifier(table)} ({column_sql}) VALUES ({value_sql})",
            [data[column] for column in columns],
        )

    # ------------------------------------------------------------------
    # Undo and operation history
    # ------------------------------------------------------------------

    def list_operations(self, limit: int = 50) -> list[dict[str, Any]]:
        operations_root = os.path.join(self.backup_dir, "operations")
        if not os.path.isdir(operations_root):
            return []
        operations: list[dict[str, Any]] = []
        for name in os.listdir(operations_root):
            manifest_path = os.path.join(operations_root, name, "operation.json")
            if not os.path.isfile(manifest_path):
                continue
            try:
                manifest = self._read_json(manifest_path)
            except (OSError, json.JSONDecodeError, KeyError):
                continue
            operations.append(
                {
                    "operation_id": manifest.get("operation_id", name),
                    "created_at": manifest.get("created_at"),
                    "completed_at": manifest.get("completed_at"),
                    "operator": manifest.get("operator"),
                    "status": manifest.get("status"),
                    "keep_id": manifest.get("keep_id"),
                    "source_ids": manifest.get("source_ids", []),
                    "summary": manifest.get("summary", {}),
                    "error": manifest.get("error"),
                }
            )
        operations.sort(key=lambda item: str(item.get("created_at") or ""), reverse=True)
        return operations[:max(1, min(int(limit), 200))]

    def undo(self, operation_id: str, operator: str = "web-user") -> dict[str, Any]:
        if not re.fullmatch(r"[A-Za-z0-9_-]{8,120}", str(operation_id)):
            raise OperationNotFound(f"Merge operation {operation_id} was not found")
        operation_dir = os.path.join(self.backup_dir, "operations", operation_id)
        manifest_path = os.path.join(operation_dir, "operation.json")
        if not os.path.isfile(manifest_path):
            raise OperationNotFound(f"Merge operation {operation_id} was not found")

        with self._operation_lock():
            manifest = self._read_json(manifest_path)
            if manifest.get("status") == "undone":
                raise DuplicateError(f"Operation {operation_id} has already been undone")
            backup_path = manifest.get("backup_file") or os.path.join(operation_dir, "backup.json")
            if not os.path.isfile(backup_path):
                raise DuplicateError(f"Metadata backup for operation {operation_id} is missing")
            backup = self._read_json(backup_path)

            self._undo_file_changes(manifest.get("files", {"copied_files": [], "moved_directories": []}))

            app_snapshot = backup.get("app")
            if app_snapshot and manifest.get("app_db_path") and os.path.isfile(manifest["app_db_path"]):
                app_connection = self._connect(manifest["app_db_path"])
                try:
                    self._restore_snapshot(app_connection, app_snapshot)
                finally:
                    app_connection.close()

            connection = self._connect(self.db_path)
            try:
                self._restore_snapshot(connection, backup["calibre"])
            finally:
                connection.close()

            manifest["status"] = "undone"
            manifest["undone_at"] = _now_iso()
            manifest["undone_by"] = str(operator or "unknown")[:120]
            self._write_json_atomic(manifest_path, manifest)
            return manifest


# Convenience functions for scripts and tests.


def scan_duplicates(db_path: str, **kwargs: Any) -> dict[str, Any]:
    return DuplicateLibraryService(db_path, **{k: v for k, v in kwargs.items() if k in {
        "backup_dir", "book_root", "app_db_path"
    }}).scan(**{k: v for k, v in kwargs.items() if k not in {"backup_dir", "book_root", "app_db_path"}})


def find_duplicate_groups(db_path: str, **kwargs: Any) -> list[dict[str, Any]]:
    return DuplicateLibraryService(
        db_path,
        backup_dir=kwargs.pop("backup_dir", None),
        book_root=kwargs.pop("book_root", None),
        app_db_path=kwargs.pop("app_db_path", None),
    ).find_groups(**kwargs)


def detect_duplicates(db_path: str, **kwargs: Any) -> list[dict[str, Any]]:
    return find_duplicate_groups(db_path, **kwargs)


def compare_duplicate_books(db_path: str, book_ids: list[int], **kwargs: Any) -> dict[str, Any]:
    return DuplicateLibraryService(
        db_path,
        backup_dir=kwargs.pop("backup_dir", None),
        book_root=kwargs.pop("book_root", None),
        app_db_path=kwargs.pop("app_db_path", None),
    ).get_comparison(book_ids)


def merge_duplicate_books(
    db_path: str,
    keep_id: int,
    source_ids: list[int],
    backup_dir: str | None = None,
    book_root: str | None = None,
    app_db_path: str | None = None,
    operator: str = "script",
) -> dict[str, Any]:
    return DuplicateLibraryService(
        db_path, backup_dir=backup_dir, book_root=book_root, app_db_path=app_db_path
    ).merge(keep_id, source_ids, operator=operator)


def undo_duplicate_merge(
    db_path: str,
    operation_id: str,
    backup_dir: str | None = None,
    book_root: str | None = None,
    app_db_path: str | None = None,
    operator: str = "script",
) -> dict[str, Any]:
    return DuplicateLibraryService(
        db_path, backup_dir=backup_dir, book_root=book_root, app_db_path=app_db_path
    ).undo(operation_id, operator=operator)


def list_duplicate_operations(db_path: str, backup_dir: str | None = None) -> list[dict[str, Any]]:
    return DuplicateLibraryService(db_path, backup_dir=backup_dir).list_operations()


# Short aliases for callers that prefer action-oriented names.
find_duplicates = find_duplicate_groups
merge_books = merge_duplicate_books
undo_merge = undo_duplicate_merge

