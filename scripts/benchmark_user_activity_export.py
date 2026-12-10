#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Benchmark and consistency checker for the user activity CSV export."""

import argparse
import csv
import resource
import sqlite3
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from sqlalchemy import create_engine, event  # noqa: E402
from sqlalchemy.orm import sessionmaker  # noqa: E402

from cps import ub, user_activity_export as export  # noqa: E402


def configure_sqlite(engine):
    @event.listens_for(engine, "connect")
    def pragma(dbapi_connection, _record):
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA journal_mode=WAL")
        cursor.execute("PRAGMA busy_timeout=30000")
        cursor.execute("PRAGMA temp_store=MEMORY")
        cursor.close()


def utc_text(value):
    return value.strftime("%Y-%m-%d %H:%M:%S.%f")


def generate_database(path, users, downloads_per_user, favorites_per_user, reads_per_user):
    db_path = Path(path)
    db_path.unlink(missing_ok=True)
    for suffix in ("-wal", "-shm"):
        Path(str(db_path) + suffix).unlink(missing_ok=True)

    engine = create_engine("sqlite:///{}".format(db_path))
    configure_sqlite(engine)
    ub.Base.metadata.create_all(engine)
    engine.dispose()

    base_time = datetime(2026, 1, 1, 0, 0, 0)
    connection = sqlite3.connect(str(db_path), timeout=30)
    try:
        connection.execute("PRAGMA journal_mode=WAL")
        connection.execute("PRAGMA synchronous=NORMAL")
        cursor = connection.cursor()

        user_rows = []
        shelf_rows = []
        for user_id in range(1, users + 1):
            name = "user-{:05d}".format(user_id)
            user_rows.append((
                user_id, name, name + "@example.test", 0, "en", 1, "all", "{}"))
            shelf_rows.append((
                user_id, "shelf-{:05d}".format(user_id),
                "favorites-{:05d}".format(user_id), 0, user_id, 0,
                utc_text(base_time + timedelta(seconds=user_id)),
                utc_text(base_time + timedelta(seconds=user_id))))
        cursor.executemany(
            "INSERT INTO user (id, name, email, role, locale, sidebar_view, "
            "default_language, view_settings) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            user_rows)
        cursor.executemany(
            "INSERT INTO shelf (id, uuid, name, is_public, user_id, kobo_sync, "
            "created, last_modified) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            shelf_rows)

        download_rows = []
        favorite_rows = []
        read_rows = []
        for user_id in range(1, users + 1):
            for index in range(downloads_per_user):
                recorded_at = base_time + timedelta(days=index, seconds=user_id + index * 60)
                download_rows.append((
                    None, 100000 + user_id * 100 + index, user_id, utc_text(recorded_at)))
            for index in range(favorites_per_user):
                recorded_at = base_time + timedelta(days=10 + index, seconds=user_id)
                favorite_rows.append((
                    None, 200000 + user_id * 100 + index, index + 1, user_id,
                    utc_text(recorded_at)))
            for index in range(reads_per_user):
                recorded_at = base_time + timedelta(days=40 + index, seconds=user_id)
                read_rows.append((
                    None, 300000 + user_id * 10 + index, user_id, 2,
                    utc_text(recorded_at), None, 1))

        cursor.executemany(
            "INSERT INTO downloads (id, book_id, user_id, download_time) VALUES (?, ?, ?, ?)",
            download_rows)
        cursor.executemany(
            "INSERT INTO book_shelf_link (id, book_id, \"order\", shelf, date_added) "
            "VALUES (?, ?, ?, ?, ?)", favorite_rows)
        cursor.executemany(
            "INSERT INTO book_read_link (id, book_id, user_id, read_status, last_modified, "
            "last_time_started_reading, times_started_reading) VALUES (?, ?, ?, ?, ?, ?, ?)",
            read_rows)
        connection.commit()
    finally:
        connection.close()


def read_csv_output(output_path):
    with open(output_path, "r", encoding="utf-8", newline="") as handle:
        return list(csv.DictReader(handle))


def verify_output(db_path, rows):
    connection = sqlite3.connect(str(db_path))
    try:
        download_stats = {
            user_id: (count, last_time)
            for user_id, count, last_time in connection.execute(
                "SELECT user_id, COUNT(*), MAX(download_time) FROM downloads GROUP BY user_id")
        }
        favorite_stats = {
            user_id: (count, last_time)
            for user_id, count, last_time in connection.execute(
                "SELECT s.user_id, COUNT(bs.id), MAX(bs.date_added) "
                "FROM book_shelf_link bs JOIN shelf s ON s.id = bs.shelf GROUP BY s.user_id")
        }
        read_stats = {
            user_id: last_time
            for user_id, last_time in connection.execute(
                "SELECT user_id, MAX(last_modified) FROM book_read_link GROUP BY user_id")
        }

        assert len(rows) == len({row["user_id"] for row in rows})
        for row in rows:
            user_id = int(row["user_id"])
            download_count, last_download = download_stats.get(user_id, (0, None))
            favorite_count, last_favorite = favorite_stats.get(user_id, (0, None))
            last_read = read_stats.get(user_id)
            timestamps = [value for value in (last_download, last_favorite, last_read) if value]
            expected_last = max(timestamps)[:19].replace("T", " ") if timestamps else ""
            assert int(row["download_count"]) == download_count, row
            assert int(row["favorite_count"]) == favorite_count, row
            assert row["last_activity"] == expected_last, (row, expected_last)
    finally:
        connection.close()


def export_database(db_path, output_path, time_limit, memory_limit_mb):
    engine = create_engine("sqlite:///{}".format(db_path))
    configure_sqlite(engine)
    session = sessionmaker(bind=engine, future=True)()
    output = Path(output_path)
    output.parent.mkdir(parents=True, exist_ok=True)

    started = time.perf_counter()
    line_count = 0
    with open(output, "w", encoding="utf-8", newline="") as handle:
        for chunk in export.generate_user_activity_csv(session):
            handle.write(chunk)
            line_count += chunk.count("\n")
    elapsed = time.perf_counter() - started
    session.close()
    engine.dispose()

    max_rss_mb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0
    rows = read_csv_output(output)
    verify_output(db_path, rows)

    print("CSV user rows: {}".format(len(rows)))
    print("CSV physical lines: {}".format(line_count))
    print("Export elapsed: {:.3f}s (limit {}s)".format(elapsed, time_limit))
    print("Peak RSS: {:.1f} MiB (limit {} MiB)".format(max_rss_mb, memory_limit_mb))
    print("Output: {}".format(output))

    if elapsed > time_limit:
        raise SystemExit("Export exceeded time limit: {:.3f}s".format(elapsed))
    if max_rss_mb > memory_limit_mb:
        raise SystemExit("Export exceeded memory limit: {:.1f} MiB".format(max_rss_mb))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=("generate", "export", "all"), default="all")
    parser.add_argument("--db", default="/tmp/user-activity-benchmark.db")
    parser.add_argument("--output", default="/tmp/user-activity-benchmark.csv")
    parser.add_argument("--users", type=int, default=10000)
    parser.add_argument("--downloads-per-user", type=int, default=10)
    parser.add_argument("--favorites-per-user", type=int, default=5)
    parser.add_argument("--reads-per-user", type=int, default=1)
    parser.add_argument("--time-limit", type=float, default=10.0)
    parser.add_argument("--memory-limit-mb", type=float, default=128.0)
    args = parser.parse_args()

    if args.mode in ("generate", "all"):
        generate_database(args.db, args.users, args.downloads_per_user,
                          args.favorites_per_user, args.reads_per_user)
        print("Generated benchmark database: {}".format(args.db))
        print("Scale: users={}, downloads/user={}, favorites/user={}, reads/user={}".format(
            args.users, args.downloads_per_user, args.favorites_per_user, args.reads_per_user))

    if args.mode in ("export", "all"):
        export_database(args.db, args.output, args.time_limit, args.memory_limit_mb)


if __name__ == "__main__":
    main()
