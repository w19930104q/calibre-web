# -*- coding: utf-8 -*-

import hashlib
import hmac
import json
from datetime import timedelta
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from cps import notifications as n


@pytest.fixture()
def db_session():
    engine = create_engine("sqlite:///:memory:")
    for table in (
        n.NotificationEvent.__table__,
        n.NotificationDelivery.__table__,
        n.NotificationAttempt.__table__,
    ):
        table.create(engine)
    session = sessionmaker(bind=engine, future=True)()
    try:
        yield session
    finally:
        session.close()
        engine.dispose()


def make_settings(**overrides):
    values = dict(
        enabled=True,
        events=n.DEFAULT_EVENT_TYPES,
        email_enabled=False,
        email_recipients=(),
        webhook_enabled=True,
        webhook_url="https://hooks.example.test/calibre-web",
        webhook_secret="test-secret",
        retry_max=3,
        retry_interval=10,
        timeout=2,
    )
    values.update(overrides)
    return n.NotificationSettings(**values)


def test_settings_parse_and_clamp_config_values():
    config = SimpleNamespace(
        config_notifications_enabled=1,
        config_notification_events="book.imported,unknown.event,user.registered",
        config_notification_email_enabled=1,
        config_notification_email_recipients="admin@example.com; ops@example.com",
        config_notification_webhook_enabled=1,
        config_notification_webhook_url="https://hooks.example.test",
        config_notification_webhook_secret_e="secret",
        config_notification_retry_max=99,
        config_notification_retry_interval=1,
        config_notification_timeout=99,
    )

    settings = n.load_settings(config)

    assert settings.enabled is True
    assert settings.events == (n.EVENT_BOOK_IMPORTED, n.EVENT_USER_REGISTERED)
    assert settings.email_recipients == ("admin@example.com", "ops@example.com")
    assert settings.retry_max == 20
    assert settings.retry_interval == 5
    assert settings.timeout == 60


def test_emit_is_idempotent_and_persists_delivery(db_session):
    settings = make_settings()
    first = n.emit_event(
        n.EVENT_BOOK_IMPORTED,
        event_key="book.imported:42",
        entity_type="book",
        entity_id=42,
        payload={"book_id": 42, "title": "Dune", "authors": ["Frank Herbert"]},
        session=db_session,
        settings=settings,
        dispatch=False,
    )
    second = n.emit_event(
        n.EVENT_BOOK_IMPORTED,
        event_key="book.imported:42",
        entity_type="book",
        entity_id=42,
        payload={"book_id": 42, "title": "Dune", "authors": ["Frank Herbert"]},
        session=db_session,
        settings=settings,
        dispatch=False,
    )

    assert first is not None
    assert second is not None
    assert first.id == second.id
    assert db_session.query(n.NotificationEvent).count() == 1
    deliveries = db_session.query(n.NotificationDelivery).all()
    assert len(deliveries) == 1
    assert deliveries[0].channel == n.CHANNEL_WEBHOOK
    assert deliveries[0].target == settings.webhook_url
    assert deliveries[0].status == n.STATUS_PENDING


def test_emit_queues_background_dispatch_without_sending(db_session, monkeypatch):
    queued = []
    monkeypatch.setattr(n, "schedule_dispatch", lambda event_id: queued.append(event_id))

    event = n.emit_event(
        n.EVENT_USER_REGISTERED,
        event_key="user.registered:7",
        entity_id=7,
        payload={"user_id": 7, "name": "reader"},
        session=db_session,
        settings=make_settings(),
        dispatch=True,
    )

    assert event is not None
    assert queued == [event.id]
    assert db_session.query(n.NotificationDelivery).count() == 1


def test_failure_records_attempts_backoff_and_then_success(db_session, monkeypatch):
    settings = make_settings(retry_max=3)
    event = n.emit_event(
        n.EVENT_BOOK_DELETED,
        event_key="book.deleted:9",
        entity_id=9,
        payload={"book_id": 9, "title": "Deleted Book"},
        session=db_session,
        settings=settings,
        dispatch=False,
    )
    delivery = event.deliveries[0]
    calls = 0

    def failing_then_succeed(event_obj, delivery_obj, settings_obj):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RuntimeError("connection reset by peer")
        return True, 200, "ok"

    monkeypatch.setattr(n, "send_delivery", failing_then_succeed)
    now = n.utcnow()
    n.process_delivery(delivery, settings=settings, now=now, session=db_session)
    db_session.refresh(delivery)

    assert delivery.status == n.STATUS_RETRYING
    assert delivery.attempts == 1
    assert delivery.next_retry_at is not None
    assert delivery.next_retry_at > now
    assert delivery.last_error.startswith("RuntimeError:")
    assert db_session.query(n.NotificationAttempt).count() == 1

    delivery.next_retry_at = n.utcnow() - timedelta(seconds=1)
    db_session.commit()
    n.process_delivery(delivery, settings=settings, now=n.utcnow(), session=db_session)
    db_session.refresh(delivery)
    n.refresh_event_status(event, db_session)
    db_session.commit()
    db_session.refresh(event)

    assert calls == 2
    assert delivery.status == n.STATUS_SUCCESS
    assert delivery.attempts == 2
    assert delivery.delivered_at is not None
    assert db_session.query(n.NotificationAttempt).count() == 2
    assert event.status == n.STATUS_SUCCESS


def test_exhausted_retries_become_dead_and_manual_reset_clears_attempts(
    db_session, monkeypatch
):
    monkeypatch.setattr(n, "schedule_dispatch", lambda event_id: None)
    settings = make_settings(retry_max=2)
    event = n.emit_event(
        n.EVENT_USER_DELETED,
        event_key="user.deleted:3",
        entity_id=3,
        payload={"user_id": 3, "name": "gone"},
        session=db_session,
        settings=settings,
        dispatch=False,
    )
    delivery = event.deliveries[0]
    monkeypatch.setattr(n, "send_delivery", lambda *args: (False, 500, "server error"))

    n.process_delivery(delivery, settings=settings, now=n.utcnow(), session=db_session)
    n.process_delivery(delivery, settings=settings, now=n.utcnow(), session=db_session)
    db_session.refresh(delivery)

    assert delivery.status == n.STATUS_DEAD
    assert delivery.attempts == 2
    assert delivery.next_retry_at is None
    assert db_session.query(n.NotificationAttempt).count() == 2

    reset = n.reset_delivery(delivery.id, session=db_session)
    assert reset.status == n.STATUS_PENDING
    assert reset.attempts == 0
    assert reset.next_retry_at is not None


def test_send_email_uses_configured_starttls_smtp(monkeypatch):
    config = SimpleNamespace(
        mail_server="smtp.example.test",
        mail_port=587,
        mail_use_ssl=1,
        mail_login="smtp-user",
        mail_password_e="smtp-password",
        mail_from="Library <library@example.test>",
        mail_server_type=0,
        mail_gmail_token={},
    )
    monkeypatch.setattr(n, "_get_config", lambda: config)
    sent_messages = []

    class FakeSMTP:
        def __init__(self, host, port, timeout):
            self.host = host
            self.port = port
            self.timeout = timeout
            self.starttls_called = False
            self.login_args = None

        def starttls(self, context=None):
            self.starttls_called = True

        def login(self, username, password):
            self.login_args = (username, password)

        def send_message(self, message):
            sent_messages.append(message)

        def quit(self):
            pass

        def close(self):
            pass

    monkeypatch.setattr(n.smtplib, "SMTP", FakeSMTP)
    event = n.NotificationEvent(
        event_key="user.created:9",
        event_type=n.EVENT_USER_CREATED,
        title="User account created: reader",
        message="User account created: reader",
    )
    delivery = n.NotificationDelivery(id=9, channel=n.CHANNEL_EMAIL, target="admin@example.test")

    success, status_code, detail = n.send_email(event, delivery, make_settings(timeout=7))

    assert success is True
    assert status_code == 250
    assert "accepted" in detail.lower()
    assert len(sent_messages) == 1
    message = sent_messages[0]
    assert message["From"] == "Library <library@example.test>"
    assert message["To"] == "admin@example.test"
    assert message["Subject"] == "User account created: reader"
    assert message["X-Calibre-Web-Event"] == n.EVENT_USER_CREATED


def test_send_email_rejects_unconfigured_smtp(monkeypatch):
    config = SimpleNamespace(
        mail_server=n.constants.DEFAULT_MAIL_SERVER,
        mail_port=25,
        mail_use_ssl=0,
        mail_login="",
        mail_password_e="",
        mail_from="",
        mail_server_type=0,
        mail_gmail_token={},
    )
    monkeypatch.setattr(n, "_get_config", lambda: config)
    event = n.NotificationEvent(event_key="k", event_type=n.EVENT_TEST, title="test", message="test")
    delivery = n.NotificationDelivery(id=1, channel=n.CHANNEL_EMAIL, target="admin@example.test")

    with pytest.raises(RuntimeError, match="SMTP server is not configured"):
        n.send_email(event, delivery, make_settings())


def test_webhook_payload_is_signed_with_configured_secret(monkeypatch):
    event = n.NotificationEvent(
        event_key="book.imported:1",
        event_type=n.EVENT_BOOK_IMPORTED,
        title="New book imported: Dune",
        message="New book imported: Dune",
        created_at=n.utcnow(),
        payload={"book_id": 1, "title": "Dune"},
    )
    delivery = n.NotificationDelivery(
        id=11,
        channel=n.CHANNEL_WEBHOOK,
        target="https://hooks.example.test/calibre-web",
    )
    captured = {}

    class FakeResponse:
        status_code = 200
        text = "accepted"

    def fake_post(url, data, headers, timeout):
        captured.update(url=url, data=data, headers=headers, timeout=timeout)
        return FakeResponse()

    monkeypatch.setattr(n.requests, "post", fake_post)
    settings = make_settings(webhook_secret="abc-secret")

    success, status_code, detail = n.send_webhook(event, delivery, settings)

    assert success is True
    assert status_code == 200
    assert "accepted" in detail
    body = captured["data"]
    payload = json.loads(body.decode("utf-8"))
    assert payload["event"] == n.EVENT_BOOK_IMPORTED
    assert payload["data"]["book_id"] == 1
    expected_signature = hmac.new(b"abc-secret", body, hashlib.sha256).hexdigest()
    assert captured["headers"]["X-Calibre-Web-Signature"] == f"sha256={expected_signature}"
    assert captured["headers"]["X-Calibre-Web-Event-Id"] == "book.imported:1"
    assert captured["timeout"] == 2


def test_non_selected_event_is_not_created(db_session):
    settings = make_settings(events=(n.EVENT_BOOK_IMPORTED,))
    event = n.emit_event(
        n.EVENT_USER_REGISTERED,
        event_key="user.registered:not-selected",
        session=db_session,
        settings=settings,
        dispatch=False,
    )
    assert event is None
    assert db_session.query(n.NotificationEvent).count() == 0
