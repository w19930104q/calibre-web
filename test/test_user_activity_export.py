# -*- coding: utf-8 -*-

import csv
import io
import os
import sys
from datetime import datetime, timedelta
from types import SimpleNamespace

import pytest
from flask import Flask, g
from sqlalchemy import create_engine, event, inspect
from sqlalchemy.orm import sessionmaker

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from cps import config, constants, cli_param, ub, user_activity_export as export


def make_user(session, seq, name=None, role=constants.ROLE_USER):
    user_name = name or "user-{}".format(seq)
    user = ub.User(
        name=user_name,
        email="{}@example.test".format(user_name),
        role=role,
        password="password-hash",
    )
    session.add(user)
    session.commit()
    return user


def as_dt(value):
    return datetime.fromisoformat(value)


def add_activity(session, user, downloads=(), favorites=(), reads=()):
    for book_id, recorded_at in downloads:
        session.add(ub.Downloads(
            user_id=user.id, book_id=book_id, download_time=as_dt(recorded_at)))

    for shelf_name, links in favorites:
        shelf = ub.Shelf(name=shelf_name, user_id=user.id, is_public=0)
        session.add(shelf)
        for book_id, recorded_at in links:
            shelf.books.append(ub.BookShelf(
                book_id=book_id, date_added=as_dt(recorded_at)))

    for book_id, recorded_at in reads:
        session.add(ub.ReadBook(
            user_id=user.id,
            book_id=book_id,
            read_status=ub.ReadBook.STATUS_FINISHED,
            last_modified=as_dt(recorded_at),
        ))
    session.commit()


def read_export(session, **kwargs):
    chunks = list(export.generate_user_activity_csv(session, **kwargs))
    text = "".join(chunks)
    return list(csv.DictReader(io.StringIO(text))), text


@pytest.fixture()
def db(tmp_path):
    db_path = tmp_path / "user_activity.db"
    engine = create_engine("sqlite:///{}".format(db_path), future=True)

    @event.listens_for(engine, "connect")
    def configure_sqlite(dbapi_connection, _connection_record):
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA journal_mode=WAL")
        cursor.execute("PRAGMA busy_timeout=10000")
        cursor.close()

    ub.Base.metadata.create_all(engine)
    session = sessionmaker(bind=engine, future=True)()
    old_session = ub.session
    ub.session = session
    try:
        yield SimpleNamespace(session=session, engine=engine, path=db_path)
    finally:
        session.close()
        engine.dispose()
        ub.session = old_session


def test_export_aggregates_downloads_favorites_and_latest_activity(db):
    session = db.session
    alice = make_user(session, 1)
    bob = make_user(session, 2)
    make_user(session, 3)

    add_activity(
        session, alice,
        downloads=[
            (101, "2026-01-01T10:00:00"),
            (101, "2026-01-02T10:00:00"),
            (102, "2026-02-01T10:00:00"),
        ],
        favorites=[
            ("Alice shelves", [
                (201, "2026-01-05T09:00:00"),
                (202, "2026-01-06T09:00:00"),
            ]),
        ],
        reads=[(301, "2026-03-01T10:00:00")],
    )
    add_activity(
        session, bob,
        downloads=[(103, "2025-12-01T10:00:00")],
        favorites=[("Bob shelves", [(203, "2026-01-10T09:00:00")])],
    )

    rows, csv_text = read_export(session)

    assert csv_text.startswith(",".join(export.CSV_HEADER) + "\r\n")
    assert [row["user_name"] for row in rows] == ["user-1", "user-2", "user-3"]
    by_user = {row["user_name"]: row for row in rows}

    assert by_user["user-1"] == {
        "user_id": str(alice.id),
        "user_name": "user-1",
        "email": "user-1@example.test",
        "download_count": "3",
        "favorite_count": "2",
        "last_activity": "2026-03-01 10:00:00",
    }
    assert by_user["user-2"] == {
        "user_id": str(bob.id),
        "user_name": "user-2",
        "email": "user-2@example.test",
        "download_count": "1",
        "favorite_count": "1",
        "last_activity": "2026-01-10 09:00:00",
    }
    assert by_user["user-3"]["download_count"] == "0"
    assert by_user["user-3"]["favorite_count"] == "0"
    assert by_user["user-3"]["last_activity"] == ""


def test_time_range_and_user_filter_apply_to_every_metric(db):
    session = db.session
    alice = make_user(session, 1)
    bob = make_user(session, 2)

    add_activity(
        session, alice,
        downloads=[
            (101, "2026-01-01T10:00:00"),
            (101, "2026-01-02T10:00:00"),
            (102, "2026-02-01T10:00:00"),
        ],
        favorites=[("Alice shelves", [
            (201, "2026-01-05T09:00:00"),
            (202, "2026-01-06T09:00:00"),
        ])],
        reads=[(301, "2026-03-01T10:00:00")],
    )
    add_activity(
        session, bob,
        downloads=[(103, "2025-12-01T10:00:00")],
        favorites=[("Bob shelves", [(203, "2026-01-10T09:00:00")])],
    )

    start = export.parse_export_date("2026-01-01")
    end = export.parse_export_date("2026-01-31", is_end=True)
    rows, _ = read_export(session, start=start, end=end)
    by_user = {row["user_name"]: row for row in rows}

    assert by_user["user-1"]["download_count"] == "2"
    assert by_user["user-1"]["favorite_count"] == "2"
    assert by_user["user-1"]["last_activity"] == "2026-01-06 09:00:00"
    assert by_user["user-2"]["download_count"] == "0"
    assert by_user["user-2"]["favorite_count"] == "1"
    assert by_user["user-2"]["last_activity"] == "2026-01-10 09:00:00"

    day_start = export.parse_export_date("2026-02-01")
    day_end = export.parse_export_date("2026-02-01", is_end=True)
    filtered_rows, _ = read_export(
        session, user_ids=[alice.id], start=day_start, end=day_end)
    assert len(filtered_rows) == 1
    assert filtered_rows[0]["user_id"] == str(alice.id)
    assert filtered_rows[0]["download_count"] == "1"
    assert filtered_rows[0]["favorite_count"] == "0"
    assert filtered_rows[0]["last_activity"] == "2026-02-01 10:00:00"


def test_date_and_user_id_parsing_supports_iso_and_aliases():
    assert export.parse_export_date("2026-01-02") == datetime(2026, 1, 2, 0, 0, 0)
    end = export.parse_export_date("2026-01-02", is_end=True)
    assert end == datetime(2026, 1, 2, 23, 59, 59, 999999)
    assert export.parse_export_date("2026-01-02T03:04:05+02:00") == datetime(
        2026, 1, 2, 1, 4, 5)
    assert export.parse_export_date("2026-01-02T03:04:05Z") == datetime(
        2026, 1, 2, 3, 4, 5)
    assert export.parse_user_ids(["1", "2,3", "3", " 4 "]) == [1, 2, 3, 4]

    with pytest.raises(ValueError):
        export.parse_export_date("2026-13-01")
    with pytest.raises(ValueError):
        export.parse_user_ids(["not-an-id"])


def test_snapshot_cutoff_excludes_activities_after_export_start(db, monkeypatch):
    session = db.session
    user = make_user(session, 9)
    fixed_cutoff = datetime(2026, 6, 1, 12, 0, 0)
    monkeypatch.setattr(export, "current_utc", lambda: fixed_cutoff)

    session.add_all([
        ub.Downloads(user_id=user.id, book_id=1,
                     download_time=fixed_cutoff - timedelta(seconds=1)),
        ub.Downloads(user_id=user.id, book_id=2,
                     download_time=fixed_cutoff + timedelta(seconds=1)),
    ])
    session.commit()

    rows, _ = read_export(session, user_ids=[user.id])
    assert len(rows) == 1
    assert rows[0]["download_count"] == "1"
    assert rows[0]["last_activity"] == "2026-06-01 11:59:59"


def test_update_download_records_every_repeated_download(db):
    session = db.session
    user = make_user(session, 10)

    ub.update_download(500, user.id)
    ub.update_download(500, user.id)

    assert session.query(ub.Downloads).filter_by(
        user_id=user.id, book_id=500).count() == 2
    rows, _ = read_export(session, user_ids=[user.id])
    assert rows[0]["download_count"] == "2"


def test_legacy_downloads_migration_adds_time_and_indexes(tmp_path):
    db_path = tmp_path / "legacy-activity.db"
    engine = create_engine("sqlite:///{}".format(db_path))
    with engine.begin() as connection:
        connection.exec_driver_sql(
            "CREATE TABLE downloads (id INTEGER PRIMARY KEY, book_id INTEGER, user_id INTEGER)")
        connection.exec_driver_sql(
            "CREATE TABLE shelf (id INTEGER PRIMARY KEY, uuid VARCHAR, name VARCHAR, "
            "is_public INTEGER, user_id INTEGER, kobo_sync BOOLEAN, created DATETIME, "
            "last_modified DATETIME)")
        connection.exec_driver_sql(
            "CREATE TABLE book_shelf_link (id INTEGER PRIMARY KEY, book_id INTEGER, \"order\" INTEGER, "
            "shelf INTEGER, date_added DATETIME)")
        connection.exec_driver_sql(
            "CREATE TABLE book_read_link (id INTEGER PRIMARY KEY, book_id INTEGER, user_id INTEGER, "
            "read_status INTEGER NOT NULL, last_modified DATETIME, "
            "last_time_started_reading DATETIME, times_started_reading INTEGER NOT NULL)")

    session = sessionmaker(bind=engine)()
    try:
        ub.migrate_downloads_table(engine, session)
        ub.migrate_activity_export_indexes(engine)

        columns = {column["name"] for column in inspect(engine).get_columns("downloads")}
        assert "download_time" in columns
        download_indexes = {index["name"] for index in inspect(engine).get_indexes("downloads")}
        assert "ix_downloads_user_id" in download_indexes
        assert "ix_downloads_download_time" in download_indexes

        shelf_link_indexes = {
            index["name"] for index in inspect(engine).get_indexes("book_shelf_link")}
        assert "ix_book_shelf_link_shelf" in shelf_link_indexes
        assert "ix_book_shelf_link_date_added" in shelf_link_indexes

        read_indexes = {index["name"] for index in inspect(engine).get_indexes("book_read_link")}
        assert "ix_book_read_link_user_id" in read_indexes
        assert "ix_book_read_link_last_modified" in read_indexes

        # Migration and index creation remain idempotent.
        ub.migrate_downloads_table(engine, session)
        ub.migrate_activity_export_indexes(engine)
    finally:
        session.close()
        engine.dispose()


@pytest.fixture()
def admin_client(db):
    session = db.session
    cli_param.gd_path = str(db.path.parent / "gdrive-test.db")
    cli_param.settings_path = str(db.path)
    for attr, value in (
        ("config_allow_reverse_proxy_header_login", 0),
        ("config_public_reg", 0),
        ("config_anonbrowse", 0),
        ("config_uploading", 0),
        ("config_theme", 0),
        ("config_authors_max", 0),
        ("db_configured", True),
        ("schedule_generate_book_covers", 0),
    ):
        setattr(config, attr, value)

    import cps.admin as admin_module

    application = Flask(__name__)
    application.config["SECRET_KEY"] = "test-secret"
    application.config["TEST_ACTING_USER"] = None

    @application.before_request
    def set_test_user():
        g.flask_httpauth_user = application.config["TEST_ACTING_USER"]

    application.register_blueprint(admin_module.admi)

    admin_user = make_user(session, 100, name="route-admin", role=constants.ADMIN_USER_ROLES)
    normal_user = make_user(session, 101, name="route-reader", role=constants.ROLE_USER)
    add_activity(
        session, admin_user,
        downloads=[(900, "2026-01-15T12:00:00")],
        favorites=[("Admin shelf", [(901, "2026-01-16T12:00:00")])],
        reads=[(902, "2026-01-17T12:00:00")],
    )
    add_activity(
        session, normal_user,
        downloads=[(903, "2025-12-15T12:00:00")],
        favorites=[("Reader shelf", [(904, "2026-02-16T12:00:00")])],
    )

    application.config["TEST_ACTING_USER"] = admin_user
    return application.test_client(), application, admin_user, normal_user


def test_admin_route_returns_filtered_csv(admin_client):
    client, _application, _admin, _reader = admin_client

    response = client.get(
        "/admin/user_activity/export?start_date=2026-01-01&end_date=2026-01-31")
    assert response.status_code == 200
    assert response.mimetype == "text/csv"
    disposition = response.headers["Content-Disposition"]
    assert disposition.startswith("attachment; filename=user_activity_")
    assert disposition.endswith(".csv")

    rows = list(csv.DictReader(io.StringIO(response.data.decode("utf-8"))))
    by_user = {row["user_name"]: row for row in rows}
    assert by_user["route-admin"]["download_count"] == "1"
    assert by_user["route-admin"]["favorite_count"] == "1"
    assert by_user["route-admin"]["last_activity"] == "2026-01-17 12:00:00"
    assert by_user["route-reader"]["download_count"] == "0"
    assert by_user["route-reader"]["favorite_count"] == "0"
    assert by_user["route-reader"]["last_activity"] == ""


def test_admin_route_rejects_bad_and_reversed_ranges(admin_client):
    client, _application, _admin, _reader = admin_client

    bad_date = client.get("/admin/user_activity/export?start=not-a-date")
    assert bad_date.status_code == 400

    reversed_range = client.get(
        "/admin/user_activity/export?start=2026-02-01&end=2026-01-01")
    assert reversed_range.status_code == 400


def test_admin_route_requires_admin_role(admin_client):
    client, application, _admin, normal_user = admin_client
    application.config["TEST_ACTING_USER"] = normal_user

    response = client.get("/admin/user_activity/export")
    assert response.status_code == 403
