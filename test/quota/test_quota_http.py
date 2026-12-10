# -*- coding: utf-8 -*-
"""HTTP-level integration tests for quota enforcement.

These tests mount the real shelf blueprint and the real download helper on a
minimal Flask application with a temporary settings database, so the failure
paths (403 with an explicit message) are exercised through the WSGI stack.
"""
import os
import sys
import tempfile
from unittest import mock

import pytest
from flask import Flask

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))

from sqlalchemy import create_engine  # noqa: E402
from sqlalchemy.orm import scoped_session, sessionmaker  # noqa: E402

from cps import ub  # noqa: E402
from cps.cw_login import LoginManager, login_user  # noqa: E402
from cps import cli_param  # noqa: E402

# gdriveutils reads cli_param.gd_path at import time; assign valid paths
# directly so argparse does not try to parse pytest's own arguments.
_temp_dir = tempfile.mkdtemp(prefix="cw_quota_test_")
cli_param.gd_path = os.path.join(_temp_dir, "gdrive.db")
cli_param.settings_path = os.path.join(_temp_dir, "app.db")


@pytest.fixture()
def app(tmp_path):
    db_path = tmp_path / "http_quota.db"
    engine = create_engine("sqlite:///{}".format(db_path))
    ub.Base.metadata.create_all(engine)
    session = scoped_session(sessionmaker(bind=engine))()
    old_session = ub.session
    ub.session = session

    application = Flask(__name__)
    application.config["SECRET_KEY"] = "test-secret"
    application.config["WTF_CSRF_ENABLED"] = False
    from flask_babel import Babel
    Babel(application)
    login_manager = LoginManager(application)
    login_manager.anonymous_user = ub.Anonymous

    # The minimal app does not load the full configuration table; provide the
    # attributes the auth decorators and shelf code read.
    from cps import config
    for attr in ("config_allow_reverse_proxy_header_login", "config_anonbrowse",
                 "config_kobo_sync", "config_unicode_filename"):
        if not hasattr(config, attr):
            setattr(config, attr, 0)

    @login_manager.user_loader
    def load_user(user_id):
        return session.query(ub.User).filter(ub.User.id == int(user_id)).first()

    from cps import shelf as shelf_module
    application.register_blueprint(shelf_module.shelf)

    # No real calibre library is available; every book id is treated as valid.
    shelf_module.calibre_db.get_filtered_book = lambda book_id, allow_show_archived=False: mock.Mock(id=book_id)

    # A download route that uses the production helper, with the calibre library
    # lookup replaced so no real calibre database is needed.
    from cps import helper

    @application.route("/download/<int:book_id>/<book_format>")
    def fake_download(book_id, book_format):
        fake_book = mock.Mock()
        fake_book.id = book_id
        fake_book.title = "Title"
        fake_book.authors = []
        fake_book.path = "path"
        with mock.patch.object(helper.calibre_db, "get_filtered_book", return_value=fake_book), \
                mock.patch.object(helper.calibre_db, "get_book_format", return_value=mock.Mock(name="data")), \
                mock.patch.object(helper, "do_download_file", return_value="FILE"), \
                mock.patch.object(helper, "get_valid_filename", side_effect=lambda name, **kw: name), \
                mock.patch("cps.helper.current_user") as cu:
            cu.is_authenticated = True
            cu.id = session.query(ub.User).filter(ub.User.name == "quota_user").first().id
            return helper.get_download_link(book_id, book_format, "")

    yield application, session
    ub.session = old_session
    session.close()
    engine.dispose()


def make_user(session, name, **quotas):
    user = ub.User()
    user.name = name
    user.email = name + "@example.com"
    user.role = 0
    user.password = "x"
    for key, value in quotas.items():
        setattr(user, key, value)
    session.add(user)
    session.commit()
    return user


def test_download_quota_returns_403_with_message(app):
    application, session = app
    user = make_user(session, "quota_user", download_quota=1)
    ub.update_download(77, user.id)  # quota already consumed by one book

    with application.test_request_context():
        login_user(user)
        client = application.test_client()
        # new book -> blocked
        resp = client.get("/download/99/epub")
        assert resp.status_code == 403
        assert b"Download quota reached" in resp.data
        # re-download of the already recorded book -> allowed (mocked file response)
        resp = client.get("/download/77/epub")
        assert resp.status_code == 200


def test_shelf_quota_returns_403_with_message(app):
    application, session = app
    user = make_user(session, "quota_user", shelf_quota=1)
    shelf = ub.Shelf(name="my shelf", is_public=0, user_id=user.id)
    session.add(shelf)
    session.commit()
    shelf.books.append(ub.BookShelf(book_id=1, order=1))
    session.commit()

    with application.test_request_context():
        login_user(user)
        client = application.test_client()
        resp = client.post("/shelf/add/{}/2".format(shelf.id),
                           headers={"X-Requested-With": "XMLHttpRequest"})
        assert resp.status_code == 403
        assert b"quota reached" in resp.data.lower()


def test_unlimited_quota_allows_download(app):
    application, session = app
    user = make_user(session, "quota_user")  # 0 = unlimited
    with application.test_request_context():
        login_user(user)
        client = application.test_client()
        resp = client.get("/download/5/epub")
        assert resp.status_code == 200


def test_admin_quota_parsing():
    from cps.admin import _parse_quota, _apply_user_quotas

    assert _parse_quota("") == (0, None)
    assert _parse_quota(None) == (0, None)
    assert _parse_quota("5") == (5, None)
    assert _parse_quota(" 12 ")[0] == 12
    assert _parse_quota("-3")[1] is not None
    assert _parse_quota("abc")[1] is not None

    class Dummy:
        download_quota = None
        shelf_quota = None

    content = Dummy()
    error = _apply_user_quotas({"download_quota": "10", "shelf_quota": "20"}, content)
    assert error is None
    assert content.download_quota == 10
    assert content.shelf_quota == 20
    error = _apply_user_quotas({"download_quota": "x", "shelf_quota": "1"}, content)
    assert error is not None
