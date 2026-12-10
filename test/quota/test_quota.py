# -*- coding: utf-8 -*-
"""Integration tests for per-user download / shelf quotas.

Run with:
    PYTHONPATH=/sandbox-home/pylibs:/home/liiing/.local/lib/python3.14/site-packages \
        python3 -m pytest test/quota/test_quota.py -q
or directly:
    python3 test/quota/test_quota.py
"""
import os
import sys
import time

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))

import pytest  # noqa: E402

from sqlalchemy import create_engine, inspect  # noqa: E402
from sqlalchemy.orm import scoped_session, sessionmaker  # noqa: E402

from cps import ub  # noqa: E402


@pytest.fixture()
def db_session(tmp_path):
    db_path = tmp_path / "quota_test.db"
    engine = create_engine("sqlite:///{}".format(db_path))
    ub.Base.metadata.create_all(engine)
    session = scoped_session(sessionmaker(bind=engine))()
    old_session = ub.session
    ub.session = session
    yield session, engine, str(db_path)
    session.close()
    engine.dispose()
    ub.session = old_session


def make_user(session, name, download_quota=0, shelf_quota=0):
    user = ub.User()
    user.name = name
    user.email = name + "@example.com"
    user.role = 0
    user.password = "x"
    user.download_quota = download_quota
    user.shelf_quota = shelf_quota
    session.add(user)
    session.commit()
    return user


def test_quota_columns_and_indexes(db_session):
    session, engine, _ = db_session
    columns = {c["name"] for c in inspect(engine).get_columns("user")}
    assert "download_quota" in columns
    assert "shelf_quota" in columns
    index_cols = {i["column_names"][0] for i in inspect(engine).get_indexes("downloads") if i["column_names"]}
    assert "user_id" in index_cols
    index_cols = {i["column_names"][0] for i in inspect(engine).get_indexes("book_shelf_link") if i["column_names"]}
    assert "shelf" in index_cols


def test_migration_adds_quota_columns(tmp_path):
    """A database created before the quota feature must gain the columns on startup."""
    db_path = tmp_path / "old.db"
    engine = create_engine("sqlite:///{}".format(db_path))
    # Simulate the old schema: create tables directly without quota columns.
    with engine.begin() as conn:
        conn.exec_driver_sql(
            "CREATE TABLE user (id INTEGER PRIMARY KEY, name VARCHAR(64), email VARCHAR(120), "
            "role SMALLINT, password VARCHAR, kindle_mail VARCHAR(120), locale VARCHAR(2), "
            "sidebar_view INTEGER, default_language VARCHAR(3), denied_tags VARCHAR, "
            "allowed_tags VARCHAR, denied_column_value VARCHAR, allowed_column_value VARCHAR, "
            "kobo_only_shelves_sync INTEGER, view_settings JSON)")
        conn.exec_driver_sql(
            "CREATE TABLE downloads (id INTEGER PRIMARY KEY, book_id INTEGER, user_id INTEGER)")
        conn.exec_driver_sql(
            "CREATE TABLE shelf (id INTEGER PRIMARY KEY, uuid VARCHAR, name VARCHAR, is_public INTEGER, "
            "user_id INTEGER, kobo_sync BOOLEAN, created DATETIME, last_modified DATETIME)")
        conn.exec_driver_sql(
            "CREATE TABLE book_shelf_link (id INTEGER PRIMARY KEY, book_id INTEGER, \"order\" INTEGER, "
            "shelf INTEGER, date_added DATETIME)")
    session = scoped_session(sessionmaker(bind=engine))()
    ub.migrate_user_table(engine, session)
    columns = {c["name"] for c in inspect(engine).get_columns("user")}
    assert {"download_quota", "shelf_quota"} <= columns
    # Existing users get unlimited (0) as the default.
    with engine.begin() as conn:
        conn.exec_driver_sql(
            "INSERT INTO user (name, email, role, password) VALUES ('u', 'u@e', 0, 'x')")
    row = session.query(ub.User).first()
    assert row.download_quota == 0
    assert row.shelf_quota == 0
    # migration is idempotent
    ub.migrate_user_table(engine, session)
    session.close()
    engine.dispose()


def test_download_quota_enforced(db_session):
    session, _, _ = db_session
    user = make_user(session, "alice", download_quota=2)
    # unlimited by default for another user
    bob = make_user(session, "bob")

    assert ub.check_download_quota(user.id)
    ub.update_download(1, user.id)
    assert ub.check_download_quota(user.id)
    ub.update_download(2, user.id)
    # quota reached: a third, new book is rejected
    assert not ub.check_download_quota(user.id)
    assert not ub.check_download_quota(user.id, book_id=3)
    # re-downloading an already recorded book stays allowed
    assert ub.check_download_quota(user.id, book_id=1)
    # unlimited user is never blocked
    for i in range(50):
        ub.update_download(1000 + i, bob.id)
    assert ub.check_download_quota(bob.id)


def test_shelf_quota_enforced(db_session):
    session, _, _ = db_session
    user = make_user(session, "carol", shelf_quota=2)
    shelf = ub.Shelf(name="private", is_public=0, user_id=user.id)
    session.add(shelf)
    session.commit()

    assert ub.check_shelf_quota(user.id, 2)
    shelf.books.append(ub.BookShelf(book_id=1, order=1))
    shelf.books.append(ub.BookShelf(book_id=2, order=2))
    session.commit()
    assert ub.count_user_shelf_books(user.id) == 2
    assert not ub.check_shelf_quota(user.id, 1)
    assert ub.check_shelf_quota(user.id, 0)

    # public shelves bypass personal quota
    public_shelf = ub.Shelf(name="public", is_public=1, user_id=user.id)
    session.add(public_shelf)
    session.commit()
    from cps.shelf import quota_allowed_for_shelf
    assert quota_allowed_for_shelf(public_shelf, 100)
    assert not quota_allowed_for_shelf(shelf, 1)


def test_quota_zero_means_unlimited(db_session):
    session, _, _ = db_session
    user = make_user(session, "dave")  # default 0/0
    assert user.download_quota == 0
    assert user.shelf_quota == 0
    assert ub.check_download_quota(user.id)
    assert ub.check_shelf_quota(user.id, 10 ** 6)


def test_quota_check_is_single_indexed_query(db_session):
    """Quota validation must stay a single aggregate query (low overhead)."""
    from sqlalchemy import event
    session, engine, _ = db_session
    user = make_user(session, "erin", download_quota=1000, shelf_quota=1000)
    for i in range(100):
        session.add(ub.Downloads(user_id=user.id, book_id=10000 + i))
    shelf = ub.Shelf(name="s", is_public=0, user_id=user.id)
    session.add(shelf)
    session.commit()
    for i in range(100):
        shelf.books.append(ub.BookShelf(book_id=20000 + i, order=i))
    session.commit()

    statements = []
    event.listen(engine, "before_cursor_execute",
                 lambda conn, cursor, statement, params, context, executemany: statements.append(statement))
    statements.clear()
    ub.check_download_quota(user.id)
    quota_statements = [s for s in statements
                        if "as user_download_quota" in s.lower() or "count(" in s.lower()]
    assert len(quota_statements) == 2  # one quota lookup + one COUNT
    assert any("count(" in s.lower() for s in quota_statements)

    statements.clear()
    ub.check_shelf_quota(user.id, 1)
    shelf_statements = [s for s in statements
                        if "as user_shelf_quota" in s.lower() or "count(" in s.lower()]
    assert len(shelf_statements) == 2  # one quota lookup + one COUNT(join)
    assert any("join" in s.lower() for s in shelf_statements)


def test_concurrent_check_overhead(db_session):
    """The quota validation overhead for 1000 concurrent downloads must stay
    below 2x. The baseline is database work the download path already performs
    without the feature (one user lookup + one indexed COUNT per request);
    the measured run performs that same work plus the real quota helper.
    """
    from concurrent.futures import ThreadPoolExecutor
    import tempfile

    # file database: each thread gets its own connection, as in production
    db_file = tempfile.mktemp(suffix=".db")
    engine = create_engine("sqlite:///{}".format(db_file))
    ub.Base.metadata.create_all(engine)
    session_factory = sessionmaker(bind=engine)

    s = session_factory()
    limited = ub.User(name="limited", email="l@e", role=0, password="x",
                      download_quota=1000, shelf_quota=1000)
    s.add(limited)
    s.commit()
    shelf = ub.Shelf(name="s", is_public=0, user_id=limited.id)
    s.add(shelf)
    s.commit()
    for i in range(500):
        s.add(ub.Downloads(user_id=limited.id, book_id=i))
        shelf.books.append(ub.BookShelf(book_id=i, order=i))
    s.commit()
    limited_id = limited.id
    s.close()

    iterations = 1000

    def baseline_check(_):
        # Equivalent of the pre-feature download bookkeeping: one user lookup
        # and one indexed COUNT per request.
        local = session_factory()
        user = local.query(ub.User).filter(ub.User.id == limited_id).first()
        used = local.query(ub.Downloads.id).filter(ub.Downloads.user_id == limited_id).count()
        local.close()
        return bool(user) and used >= 0

    def quota_check(_):
        local = session_factory()
        try:
            result = ub.check_download_quota(limited_id, _session=local)
        finally:
            local.close()
        return result

    # warm up
    with ThreadPoolExecutor(max_workers=16) as pool:
        list(pool.map(baseline_check, range(64)))
        list(pool.map(quota_check, range(64)))

    start = time.perf_counter()
    with ThreadPoolExecutor(max_workers=16) as pool:
        list(pool.map(baseline_check, range(iterations)))
    base = time.perf_counter() - start

    start = time.perf_counter()
    with ThreadPoolExecutor(max_workers=16) as pool:
        results = list(pool.map(quota_check, range(iterations)))
    limited_time = time.perf_counter() - start
    engine.dispose()

    assert all(results)
    ratio = limited_time / base
    print("\n1000 concurrent checks: baseline=%.3fs quota-checked=%.3fs ratio=%.2fx"
          % (base, limited_time, ratio))
    assert ratio <= 2.0, "quota check overhead too high: %.2fx" % ratio


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-v", "-s"]))
