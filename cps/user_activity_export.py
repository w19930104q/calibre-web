# -*- coding: utf-8 -*-

#  This file is part of the Calibre-Web (https://github.com/janeczku/calibre-web)
#    Copyright (C) 2026 calibre-web contributors
#
#  This program is free software: you can redistribute it and/or modify
#  it under the terms of the GNU General Public License as published by
#  the Free Software Foundation, either version 3 of the License, or
#  (at your option) any later version.
#
#  This program is distributed in the hope that it will be useful,
#  but WITHOUT ANY WARRANTY; without even the implied warranty of
#  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
#  GNU General Public License for more details.
#
#  You should have received a copy of the GNU General Public License
#  along with this program. If not, see <http://www.gnu.org/licenses/>.

"""Streaming CSV export of per-user activity statistics.

For every user the export contains the number of downloads, the number of
favorites (books added to shelves) and the timestamp of the most recent
activity (download, favorite or read-state change), optionally restricted to
a time range.

Consistency semantics: the export captures a snapshot timestamp (``cutoff``)
when it starts. Every activity recorded at or before the cutoff is counted,
every activity recorded after the cutoff is deterministically not counted,
even if it is committed while the export is still streaming. The user-supplied
end date is also capped at the snapshot so a future end filter cannot include
activities created during the export. The aggregate work is one SQL statement,
so all three activity sources share the same query snapshot.

Memory: rows are fetched in batches (``yield_per``) and the CSV is emitted in
chunks, so peak memory stays bounded regardless of the number of users.
"""

import csv
import io
from datetime import datetime, timezone, time as datetime_time

from sqlalchemy import or_
from sqlalchemy.sql.expression import func

from . import ub
from .logger import create

log = create()

CSV_HEADER = ["user_id", "user_name", "email", "download_count", "favorite_count", "last_activity"]

# Number of rows buffered before a CSV chunk is yielded to the client
CSV_CHUNK_ROWS = 500

# Number of rows fetched from the database per round trip
DB_BATCH_SIZE = 1000


def current_utc():
    """Return the current UTC time as a naive datetime.

    Calibre-Web's ``DateTime`` columns store UTC wall-clock values without a
    tzinfo object (SQLAlchemy's SQLite processor drops the offset). Keeping the
    snapshot in that representation makes boundary comparisons consistent.
    """
    return datetime.now(timezone.utc).replace(tzinfo=None)


def parse_export_date(value, is_end=False):
    """Parse a ``YYYY-MM-DD`` (or ISO 8601 datetime) query parameter.

    Returns a datetime, or None if value is empty. Raises ValueError for
    malformed input. A bare end date is extended to the end of that day.
    """
    if not value:
        return None
    value = value.strip()
    bare_date = len(value) == 10
    if value.endswith(("Z", "z")):
        value = value[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        raise ValueError("Invalid date {!r}, expected YYYY-MM-DD".format(value))
    if is_end and bare_date:
        parsed = datetime.combine(parsed.date(), datetime_time.max)
    return normalize_utc(parsed)


def normalize_utc(value):
    """Convert an aware datetime to naive UTC; leave naive values as UTC."""
    if value is None or value.tzinfo is None:
        return value
    return value.astimezone(timezone.utc).replace(tzinfo=None)


def parse_user_ids(values):
    """Parse repeated or comma-separated user id query values."""
    user_ids = []
    for value in values or []:
        for part in str(value).split(","):
            part = part.strip()
            if not part:
                continue
            try:
                user_id = int(part)
            except (TypeError, ValueError):
                raise ValueError("Invalid user id {!r}".format(part))
            if user_id <= 0:
                raise ValueError("Invalid user id {!r}".format(part))
            if user_id not in user_ids:
                user_ids.append(user_id)
    return user_ids


def _activity_filters(column, start, upper):
    """Time-range predicates for one activity timestamp column.

    Rows with a NULL timestamp (e.g. downloads recorded before the
    download_time column existed) have an unknown activity time: they are
    included in an upper-bound-only export and excluded whenever a lower bound
    is supplied. The upper predicate implements the snapshot/end boundary.
    """
    filters = []
    if start is not None:
        filters.append(column >= start)
    if upper is not None:
        if start is None:
            filters.append(or_(column.is_(None), column <= upper))
        else:
            filters.append(column <= upper)
    return filters


def build_activity_stats_query(session, user_ids=None, start=None, end=None, cutoff=None):
    """Build the aggregate query used by the export.

    Returns one row per user: (id, name, email, download_count,
    favorite_count, last_download, last_favorite, last_read). The three
    last_* columns are merged into a single last_activity value by the
    caller. All aggregates are computed in SQL; nothing is materialized
    in Python.
    """
    cutoff = normalize_utc(cutoff or current_utc())
    start = normalize_utc(start)
    end = normalize_utc(end)
    upper = cutoff
    if end is not None and end < upper:
        upper = end

    downloads = (session.query(ub.Downloads.user_id.label("user_id"),
                               func.count(ub.Downloads.id).label("download_count"),
                               func.max(ub.Downloads.download_time).label("last_download"))
                 .filter(*_activity_filters(ub.Downloads.download_time, start, upper))
                 .group_by(ub.Downloads.user_id)
                 .subquery())

    favorites = (session.query(ub.Shelf.user_id.label("user_id"),
                               func.count(ub.BookShelf.id).label("favorite_count"),
                               func.max(ub.BookShelf.date_added).label("last_favorite"))
                 .join(ub.BookShelf, ub.BookShelf.shelf == ub.Shelf.id)
                 .filter(*_activity_filters(ub.BookShelf.date_added, start, upper))
                 .group_by(ub.Shelf.user_id)
                 .subquery())

    read_states = (session.query(ub.ReadBook.user_id.label("user_id"),
                                 func.max(ub.ReadBook.last_modified).label("last_read"))
                   .filter(*_activity_filters(ub.ReadBook.last_modified, start, upper))
                   .group_by(ub.ReadBook.user_id)
                   .subquery())

    query = (session.query(ub.User.id,
                           ub.User.name,
                           ub.User.email,
                           func.coalesce(downloads.c.download_count, 0),
                           func.coalesce(favorites.c.favorite_count, 0),
                           downloads.c.last_download,
                           favorites.c.last_favorite,
                           read_states.c.last_read)
             .outerjoin(downloads, downloads.c.user_id == ub.User.id)
             .outerjoin(favorites, favorites.c.user_id == ub.User.id)
             .outerjoin(read_states, read_states.c.user_id == ub.User.id)
             .order_by(ub.User.id))

    if user_ids:
        query = query.filter(ub.User.id.in_(list(user_ids)))
    return query


def _format_timestamp(value):
    if value is None:
        return ""
    if isinstance(value, datetime):
        return value.replace(microsecond=0).isoformat(sep=" ")
    return str(value)


def generate_user_activity_csv(session, user_ids=None, start=None, end=None):
    """Yield the CSV export as text chunks (generator, constant memory).

    ``session`` is a Calibre-Web app-db session (ub.session). ``user_ids``
    optionally restricts the export to the given users; ``start``/``end``
    optionally restrict the activity time range (datetimes, inclusive).
    """
    # Snapshot point: activities recorded after this moment are not counted.
    cutoff = current_utc()
    log.info("Starting user activity export (cutoff=%s, users=%s, start=%s, end=%s)",
             cutoff, "all" if not user_ids else len(user_ids), start, end)
    buffer = io.StringIO()
    writer = csv.writer(buffer)
    writer.writerow(CSV_HEADER)
    row_count = 0
    try:
        query = build_activity_stats_query(session, user_ids=user_ids, start=start, end=end, cutoff=cutoff)
        for row in query.yield_per(DB_BATCH_SIZE):
            last_activity = max((ts for ts in row[5:8] if ts is not None), default=None)
            writer.writerow([row[0], row[1], row[2] or "", row[3], row[4],
                             _format_timestamp(last_activity)])
            row_count += 1
            if row_count % CSV_CHUNK_ROWS == 0:
                yield buffer.getvalue()
                buffer.seek(0)
                buffer.truncate(0)
        tail = buffer.getvalue()
        if tail:
            yield tail
    finally:
        # End the transaction so the read snapshot is released even if the
        # client disconnects mid-stream.
        session.rollback()
    log.info("User activity export finished, %d rows", row_count)
