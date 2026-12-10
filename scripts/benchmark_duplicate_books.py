#!/usr/bin/env python3
"""Generate a 50,000-book Calibre-like library and benchmark duplicate scan.

The default library contains 45,000 unique books and 5,000 normalized duplicate
copies (10,000 books in 5,000 duplicate groups).  The scan runs in a separate
process so the reported RSS is not inflated by database generation.
"""

from __future__ import annotations

import argparse
import json
import os
import resource
import shutil
import sqlite3
import subprocess
import sys
import time
import uuid

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, REPO_ROOT)

from cps.duplicate_service import DuplicateLibraryService  # noqa: E402


SCHEMA_DB = os.path.join(REPO_ROOT, "library", "metadata.db")


def create_benchmark_database(db_path: str, total_books: int = 50_000, duplicate_pairs: int = 5_000) -> None:
    base_count = total_books - duplicate_pairs
    if duplicate_pairs > base_count:
        raise ValueError("duplicate_pairs cannot exceed the number of base books")
    os.makedirs(os.path.dirname(db_path), exist_ok=True)
    if os.path.exists(db_path):
        os.remove(db_path)
    for suffix in ("-wal", "-shm"):
        path = db_path + suffix
        if os.path.exists(path):
            os.remove(path)
    shutil.copy2(SCHEMA_DB, db_path)

    conn = sqlite3.connect(db_path)
    conn.create_function("title_sort", 1, lambda title: title or "")
    conn.create_function("uuid4", 0, lambda: str(uuid.uuid4()))
    try:
        conn.execute("PRAGMA synchronous=OFF")
        conn.execute("BEGIN")
        for book_id in range(1, base_count + 1):
            title = f"Performance Book {book_id:05d}"
            author = f"Performance Author {book_id}"
            path = f"Performance Author {book_id}/Performance Book {book_id:05d}"
            conn.execute(
                """
                INSERT INTO authors(id, name, sort, link) VALUES (?, ?, ?, '')
                """,
                (book_id, author, author),
            )
            conn.execute(
                """
                INSERT INTO books(id, title, sort, author_sort, timestamp, pubdate,
                                  series_index, last_modified, path, has_cover, uuid)
                VALUES (?, ?, ?, ?, '2024-01-01 00:00:00', '2020-01-01 00:00:00',
                        1.0, '2024-01-01 00:00:00', ?, ?, ?)
                """,
                (book_id, title, title, author, path, book_id % 2, f"bench-uuid-{book_id}"),
            )
            conn.execute(
                "INSERT INTO books_authors_link(id, book, author) VALUES (?, ?, ?)",
                (book_id * 10, book_id, book_id),
            )
            conn.execute(
                """
                INSERT INTO data(id, book, format, uncompressed_size, name)
                VALUES (?, ?, 'EPUB', 1024, ?)
                """,
                (book_id, book_id, f"Performance Book {book_id:05d}"),
            )

        next_book_id = base_count
        for pair_index in range(1, duplicate_pairs + 1):
            base_id = pair_index
            next_book_id += 1
            duplicate_id = next_book_id
            variant_title = f"  performance book {base_id:05d}!! "
            variant_author = f"{base_id}, Performance Author"
            duplicate_author_id = 900_000 + base_id
            duplicate_path = f"Performance Author {base_id}/Performance Book {base_id:05d} Copy"
            conn.execute(
                "INSERT INTO authors(id, name, sort, link) VALUES (?, ?, ?, '')",
                (duplicate_author_id, variant_author, variant_author),
            )
            conn.execute(
                """
                INSERT INTO books(id, title, sort, author_sort, timestamp, pubdate,
                                  series_index, last_modified, path, has_cover, uuid)
                VALUES (?, ?, ?, ?, '2024-02-01 00:00:00', '2020-01-01 00:00:00',
                        1.0, '2024-02-01 00:00:00', ?, 1, ?)
                """,
                (
                    duplicate_id,
                    variant_title,
                    variant_title,
                    variant_author,
                    duplicate_path,
                    f"bench-uuid-dup-{duplicate_id}",
                ),
            )
            conn.execute(
                "INSERT INTO books_authors_link(id, book, author) VALUES (?, ?, ?)",
                (duplicate_id * 10, duplicate_id, duplicate_author_id),
            )
            conn.execute(
                """
                INSERT INTO data(id, book, format, uncompressed_size, name)
                VALUES (?, ?, 'PDF', 2048, ?)
                """,
                (duplicate_id, duplicate_id, f"Performance Book {base_id:05d} Copy"),
            )
        conn.commit()
        conn.execute("PRAGMA analyze")
    finally:
        conn.close()


def run_scan_only(db_path: str, backup_dir: str | None) -> int:
    service = DuplicateLibraryService(db_path, backup_dir=backup_dir)
    started = time.perf_counter()
    result = service.scan(page=None, per_page=None)
    elapsed = time.perf_counter() - started
    max_rss_kb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    report = {
        "db_path": db_path,
        "book_count": result["book_count"],
        "duplicate_groups": result["total_groups"],
        "duplicate_books": result["total_duplicate_books"],
        "service_elapsed_ms": result["elapsed_ms"],
        "wall_elapsed_s": round(elapsed, 3),
        "max_rss_mib": round(max_rss_kb / 1024, 2),
        "limit_elapsed_s": 30,
        "limit_rss_mib": 256,
        "pass_time": elapsed < 30,
        "pass_memory": max_rss_kb / 1024 <= 256,
    }
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0 if report["pass_time"] and report["pass_memory"] else 1


def main() -> int:
    parser = argparse.ArgumentParser(description="Benchmark duplicate detection at 50,000 books")
    parser.add_argument("--db", default="/tmp/cw-duplicate-benchmark/metadata.db")
    parser.add_argument("--backup-dir", default="/tmp/cw-duplicate-benchmark/backups")
    parser.add_argument("--books", type=int, default=50_000)
    parser.add_argument("--duplicate-pairs", type=int, default=5_000)
    parser.add_argument("--rebuild", action="store_true")
    parser.add_argument("--scan-only", action="store_true")
    args = parser.parse_args()

    if args.scan_only:
        return run_scan_only(args.db, args.backup_dir)

    if args.rebuild or not os.path.isfile(args.db):
        print(f"Generating {args.books} books in {args.db} ...", flush=True)
        create_benchmark_database(args.db, args.books, args.duplicate_pairs)

    command = [
        sys.executable,
        os.path.abspath(__file__),
        "--scan-only",
        "--db",
        args.db,
        "--backup-dir",
        args.backup_dir,
    ]
    completed = subprocess.run(command, check=False)
    return completed.returncode


if __name__ == "__main__":
    raise SystemExit(main())
