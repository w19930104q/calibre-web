# -*- coding: utf-8 -*-

#   This file is part of the Calibre-Web (https://github.com/janeczku/calibre-web)
#     Copyright (C) 2026 Calibre-Web contributors
#
#   This program is free software: you can redistribute it and/or modify
#   it under the terms of the GNU General Public License as published by
#   the Free Software Foundation, either version 3 of the License, or
#   (at your option) any later version.
#
#   This program is distributed in the hope that it will be useful,
#   but WITHOUT ANY WARRANTY; without even the implied warranty of
#   MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
#   GNU General Public License for more details.
#
#   You should have received a copy of the GNU General Public License
#   along with this program. If not, see <http://www.gnu.org/licenses/>.

"""Event notification outbox, delivery, retry and audit support.

The web request only creates an :class:`NotificationEvent` and its delivery
rows.  A small background worker sends newly created notifications, while an
APScheduler job scans due retries after process restarts or temporary
failures.  Unique event keys make repeated calls for the same business event
idempotent; delivery rows retain the complete retry history.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import queue
import re
import smtplib
import ssl
import threading
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from email.message import EmailMessage
from urllib.parse import urlparse

import requests
from sqlalchemy import (
    Boolean,
    Column,
    DateTime,
    ForeignKey,
    Integer,
    JSON,
    String,
    Text,
    UniqueConstraint,
    and_,
    or_,
)
from sqlalchemy.orm import backref, relationship

from . import constants, logger, ub
from .string_helper import strip_whitespaces

log = logger.create()

# Event types exposed in the administrative settings page.
EVENT_BOOK_IMPORTED = "book.imported"
EVENT_BOOK_DELETED = "book.deleted"
EVENT_BOOK_FORMAT_DELETED = "book.format_deleted"
EVENT_USER_REGISTERED = "user.registered"
EVENT_USER_CREATED = "user.created"
EVENT_USER_DELETED = "user.deleted"
EVENT_TEST = "notification.test"

EVENT_CATALOG = {
    EVENT_BOOK_IMPORTED: {
        "label": "New book imported",
        "description": "A book was uploaded or imported into the library.",
        "entity": "book",
    },
    EVENT_BOOK_DELETED: {
        "label": "Book deleted",
        "description": "A complete book and its metadata were deleted.",
        "entity": "book",
    },
    EVENT_BOOK_FORMAT_DELETED: {
        "label": "Book format deleted",
        "description": "One file format of a book was deleted.",
        "entity": "book",
    },
    EVENT_USER_REGISTERED: {
        "label": "User registered",
        "description": "A new account completed public registration.",
        "entity": "user",
    },
    EVENT_USER_CREATED: {
        "label": "User account created",
        "description": "An administrator or LDAP import created a user account.",
        "entity": "user",
    },
    EVENT_USER_DELETED: {
        "label": "User deleted",
        "description": "A user account was deleted.",
        "entity": "user",
    },
}

DEFAULT_EVENT_TYPES = tuple(EVENT_CATALOG)

STATUS_PENDING = "pending"
STATUS_SENDING = "sending"
STATUS_RETRYING = "retrying"
STATUS_SUCCESS = "success"
STATUS_DEAD = "dead"
STATUS_FAILED = "failed"
STATUS_PARTIAL = "partial"
STATUS_SKIPPED = "skipped"

CHANNEL_EMAIL = "email"
CHANNEL_WEBHOOK = "webhook"

MAX_ERROR_LENGTH = 2000


def utcnow():
    """Return a naive UTC datetime compatible with the existing columns."""
    return datetime.now(timezone.utc).replace(tzinfo=None)


@dataclass(frozen=True)
class NotificationSettings:
    enabled: bool = False
    events: tuple[str, ...] = DEFAULT_EVENT_TYPES
    email_enabled: bool = False
    email_recipients: tuple[str, ...] = ()
    webhook_enabled: bool = False
    webhook_url: str = ""
    webhook_secret: str = ""
    retry_max: int = 5
    retry_interval: int = 30
    timeout: int = 10


def _get_config():
    # Imported lazily because cps/__init__.py creates the singleton after this
    # module is registered in some startup paths.
    from . import config

    return config


def _parse_recipients(value):
    if not value:
        return ()
    parts = re.split(r"[;, \t\r\n]+", str(value))
    return tuple(strip_whitespaces(part) for part in parts if strip_whitespaces(part))


def _clamped_int(value, default, minimum, maximum):
    try:
        result = int(value)
    except (TypeError, ValueError):
        return default
    return max(minimum, min(maximum, result))


def load_settings(config_obj=None):
    """Load notification settings from the application configuration."""
    cfg = config_obj if config_obj is not None else _get_config()

    raw_events = getattr(cfg, "config_notification_events", ",".join(DEFAULT_EVENT_TYPES)) or ""
    events = tuple(
        event_type.strip()
        for event_type in str(raw_events).split(",")
        if event_type.strip() in EVENT_CATALOG
    )

    webhook_url = strip_whitespaces(getattr(cfg, "config_notification_webhook_url", "") or "")
    return NotificationSettings(
        enabled=bool(getattr(cfg, "config_notifications_enabled", False)),
        events=events,
        email_enabled=bool(getattr(cfg, "config_notification_email_enabled", False)),
        email_recipients=_parse_recipients(
            getattr(cfg, "config_notification_email_recipients", "") or ""
        ),
        webhook_enabled=bool(getattr(cfg, "config_notification_webhook_enabled", False)),
        webhook_url=webhook_url,
        webhook_secret=getattr(cfg, "config_notification_webhook_secret_e", "") or "",
        retry_max=_clamped_int(
            getattr(cfg, "config_notification_retry_max", 5), 5, 1, 20
        ),
        retry_interval=_clamped_int(
            getattr(cfg, "config_notification_retry_interval", 30), 30, 5, 3600
        ),
        timeout=_clamped_int(getattr(cfg, "config_notification_timeout", 10), 10, 1, 60),
    )


class NotificationEvent(ub.Base):
    __tablename__ = "notification_events"

    id = Column(Integer, primary_key=True)
    event_key = Column(String(191), nullable=False, unique=True, index=True)
    event_type = Column(String(64), nullable=False, index=True)
    title = Column(String(255), nullable=False, default="")
    message = Column(Text, default="")
    payload = Column(JSON, default=dict)
    entity_type = Column(String(64), default="")
    entity_id = Column(String(64), default="")
    actor = Column(String(120), default="")
    status = Column(String(16), nullable=False, default=STATUS_PENDING, index=True)
    attempts = Column(Integer, default=0)
    last_error = Column(Text, default="")
    created_at = Column(DateTime, nullable=False, default=utcnow)
    updated_at = Column(DateTime, nullable=False, default=utcnow, onupdate=utcnow)
    delivered_at = Column(DateTime)


class NotificationDelivery(ub.Base):
    __tablename__ = "notification_deliveries"
    __table_args__ = (
        UniqueConstraint(
            "event_id",
            "channel",
            "target",
            name="uq_notification_delivery_event_channel_target",
        ),
    )

    id = Column(Integer, primary_key=True)
    event_id = Column(
        Integer,
        ForeignKey("notification_events.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    channel = Column(String(16), nullable=False)
    target = Column(String(255), nullable=False)
    status = Column(String(16), nullable=False, default=STATUS_PENDING, index=True)
    attempts = Column(Integer, nullable=False, default=0)
    max_attempts = Column(Integer, nullable=False, default=5)
    next_retry_at = Column(DateTime, index=True)
    response_code = Column(Integer)
    last_error = Column(Text)
    created_at = Column(DateTime, nullable=False, default=utcnow)
    updated_at = Column(DateTime, nullable=False, default=utcnow, onupdate=utcnow)
    delivered_at = Column(DateTime)

    event = relationship(
        "NotificationEvent",
        backref=backref("deliveries", cascade="all, delete-orphan", passive_deletes=True),
    )
    attempt_records = relationship(
        "NotificationAttempt",
        back_populates="delivery",
        cascade="all, delete-orphan",
        passive_deletes=True,
        order_by="NotificationAttempt.attempt_number",
    )


class NotificationAttempt(ub.Base):
    __tablename__ = "notification_attempts"

    id = Column(Integer, primary_key=True)
    delivery_id = Column(
        Integer,
        ForeignKey("notification_deliveries.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    attempt_number = Column(Integer, nullable=False)
    success = Column(Boolean, nullable=False, default=False)
    response_code = Column(Integer)
    error = Column(Text)
    started_at = Column(DateTime, nullable=False, default=utcnow)
    finished_at = Column(DateTime)
    created_at = Column(DateTime, nullable=False, default=utcnow)

    delivery = relationship(
        "NotificationDelivery",
        back_populates="attempt_records",
    )


_dispatch_lock = threading.RLock()
_dispatch_queue: "queue.Queue[int]" = queue.Queue()
_dispatch_worker_started = False
_dispatch_worker_lock = threading.Lock()


def _json_safe(value):
    if isinstance(value, dict):
        return {str(key): _json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [_json_safe(item) for item in value]
    if isinstance(value, (datetime, timezone)):
        return value.isoformat()
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    return str(value)


def _field(label, value):
    if value is None or value == "" or value == [] or value == ():
        return ""
    if isinstance(value, (list, tuple, set)):
        value = ", ".join(str(item) for item in value)
    return f"{label}: {value}"


def build_event_content(event_type, payload=None, actor=None):
    """Build the default subject and plain-text body for an event."""
    data = payload or {}
    catalog = EVENT_CATALOG.get(event_type, {"label": event_type.replace(".", " ").title()})
    event_actor = actor or data.get("actor") or ""

    if event_type == EVENT_BOOK_IMPORTED:
        title = "New book imported: {}".format(data.get("title") or data.get("book_id") or "Unknown")
        lines = [
            title,
            "",
            _field("Book ID", data.get("book_id")),
            _field("Title", data.get("title")),
            _field("Author", data.get("authors") or data.get("author")),
            _field("Format", data.get("format")),
            _field("Uploaded by", event_actor),
            _field("Link", data.get("url")),
        ]
    elif event_type == EVENT_BOOK_DELETED:
        title = "Book deleted: {}".format(data.get("title") or data.get("book_id") or "Unknown")
        lines = [
            title,
            "",
            _field("Book ID", data.get("book_id") or data.get("entity_id")),
            _field("Title", data.get("title")),
            _field("Author", data.get("authors") or data.get("author")),
            _field("Deleted by", event_actor),
        ]
    elif event_type == EVENT_BOOK_FORMAT_DELETED:
        title = "Book format deleted: {} ({})".format(
            data.get("title") or data.get("book_id") or "Unknown",
            data.get("format") or "unknown format",
        )
        lines = [
            title,
            "",
            _field("Book ID", data.get("book_id")),
            _field("Title", data.get("title")),
            _field("Format", data.get("format")),
            _field("Deleted by", event_actor),
        ]
    elif event_type == EVENT_USER_REGISTERED:
        title = "New user registered: {}".format(data.get("name") or data.get("username") or data.get("user_id") or "Unknown")
        lines = [
            title,
            "",
            _field("User ID", data.get("user_id")),
            _field("Username", data.get("name") or data.get("username")),
            _field("Email", data.get("email")),
            _field("Locale", data.get("locale")),
        ]
    elif event_type == EVENT_USER_CREATED:
        title = "User account created: {}".format(data.get("name") or data.get("username") or data.get("user_id") or "Unknown")
        lines = [
            title,
            "",
            _field("User ID", data.get("user_id")),
            _field("Username", data.get("name") or data.get("username")),
            _field("Email", data.get("email")),
            _field("Created by", event_actor),
            _field("Source", data.get("source")),
        ]
    elif event_type == EVENT_USER_DELETED:
        title = "User deleted: {}".format(data.get("name") or data.get("username") or data.get("user_id") or "Unknown")
        lines = [
            title,
            "",
            _field("User ID", data.get("user_id")),
            _field("Username", data.get("name") or data.get("username")),
            _field("Email", data.get("email")),
            _field("Deleted by", event_actor),
        ]
    elif event_type == EVENT_TEST:
        title = "Calibre-Web notification test"
        lines = [title, "", "This is a test notification from Calibre-Web.", _field("Sent at", utcnow().isoformat())]
    else:
        title = str(data.get("title") or catalog["label"])
        lines = [title, "", str(data.get("message") or catalog.get("description", ""))]

    message = "\n".join(line for line in lines if line is not None).strip()
    return title[:255], message


def _channel_targets(settings):
    targets = []
    if settings.email_enabled:
        for recipient in settings.email_recipients:
            # The SMTP sender records an invalid address as a failed delivery.
            targets.append((CHANNEL_EMAIL, recipient[:255]))
    if settings.webhook_enabled and settings.webhook_url:
        parsed = urlparse(settings.webhook_url)
        if parsed.scheme.lower() in ("http", "https") and parsed.netloc:
            targets.append((CHANNEL_WEBHOOK, settings.webhook_url[:255]))
        else:
            log.warning("Notification webhook URL is invalid: %s", settings.webhook_url)
    return targets


def _start_dispatch_worker():
    global _dispatch_worker_started
    with _dispatch_worker_lock:
        if not _dispatch_worker_started:
            worker = threading.Thread(
                target=_dispatch_worker_loop,
                name="calibre-web-notification-dispatch",
                daemon=True,
            )
            worker.start()
            _dispatch_worker_started = True


def _dispatch_worker_loop():
    while True:
        event_id = _dispatch_queue.get()
        try:
            dispatch_event(event_id)
        except Exception:  # pragma: no cover - defensive worker boundary
            log.exception("Notification dispatch worker failed for event %s", event_id)
        finally:
            _dispatch_queue.task_done()


def schedule_dispatch(event_id):
    """Queue an event for immediate asynchronous delivery."""
    _start_dispatch_worker()
    _dispatch_queue.put(event_id)


def emit_event(
    event_type,
    *,
    event_key=None,
    entity_type=None,
    entity_id=None,
    title=None,
    message=None,
    payload=None,
    actor=None,
    session=None,
    settings=None,
    dispatch=True,
    force=False,
):
    """Create a durable notification event and its delivery rows.

    Returns the event when it was created or the existing event for a repeated
    ``event_key``.  Returns ``None`` when the event type or channels are not
    configured.  All failures are contained so callers never break the normal
    business operation.
    """
    try:
        effective_settings = settings or load_settings()
        if not force and event_type != EVENT_TEST:
            if not effective_settings.enabled or event_type not in effective_settings.events:
                return None

        db_session = session or ub.session
        key = event_key or "{}:{}".format(event_type, uuid.uuid4().hex)

        existing = (
            db_session.query(NotificationEvent)
            .filter(NotificationEvent.event_key == key)
            .one_or_none()
        )
        if existing is not None:
            log.debug("Duplicate notification event ignored: %s", key)
            return existing

        safe_payload = _json_safe(payload or {})
        built_title, built_message = build_event_content(event_type, safe_payload, actor)
        event_title = strip_whitespaces(title) or built_title
        event_message = message if message is not None else built_message

        event = NotificationEvent(
            event_key=key[:191],
            event_type=event_type[:64],
            title=event_title[:255],
            message=event_message,
            payload=safe_payload,
            entity_type=(entity_type or EVENT_CATALOG.get(event_type, {}).get("entity", ""))[:64],
            entity_id=str(entity_id)[:64] if entity_id is not None else "",
            actor=(actor or "")[:120],
            status=STATUS_PENDING,
        )
        db_session.add(event)
        db_session.flush()

        targets = _channel_targets(effective_settings)
        if not targets:
            log.info("Notification event %s has no enabled delivery target", event_type)
            db_session.rollback()
            return None

        for channel, target in targets:
            delivery = NotificationDelivery(
                event_id=event.id,
                channel=channel,
                target=target,
                status=STATUS_PENDING,
                attempts=0,
                max_attempts=effective_settings.retry_max,
                next_retry_at=utcnow(),
            )
            db_session.add(delivery)

        db_session.commit()
    except Exception:
        try:
            db_session.rollback()
        except Exception:
            pass
        log.exception("Could not create notification event %s", event_type)
        return None

    if dispatch:
        schedule_dispatch(event.id)
    return event


def emit_test_notification(session=None, settings=None):
    effective_settings = settings or load_settings()
    return emit_event(
        EVENT_TEST,
        event_key="notification.test:{}".format(uuid.uuid4().hex),
        payload={"configured_at": utcnow().isoformat()},
        session=session,
        settings=effective_settings,
        dispatch=True,
        force=True,
    )


def build_webhook_payload(event, delivery):
    created = event.created_at
    return {
        "id": event.event_key,
        "event": event.event_type,
        "event_type": event.event_type,
        "title": event.title,
        "message": event.message or "",
        "occurred_at": created.isoformat() if isinstance(created, datetime) else created,
        "created_at": created.isoformat() if isinstance(created, datetime) else created,
        "actor": event.actor or "",
        "entity": {
            "type": event.entity_type or "",
            "id": event.entity_id or "",
        },
        "data": event.payload if isinstance(event.payload, dict) else {},
        "channel": delivery.channel,
        "timestamp": utcnow().isoformat(),
    }


def send_webhook(event, delivery, settings):
    payload = build_webhook_payload(event, delivery)
    body = json.dumps(payload, ensure_ascii=False, default=str, sort_keys=True).encode("utf-8")
    headers = {
        "Content-Type": "application/json; charset=utf-8",
        "User-Agent": "Calibre-Web-Notifications",
        "X-Calibre-Web-Event": event.event_type,
        "X-Calibre-Web-Event-Id": event.event_key,
        "X-Calibre-Web-Delivery-Id": str(delivery.id),
    }
    secret = settings.webhook_secret or ""
    if secret:
        signature = hmac.new(secret.encode("utf-8"), body, hashlib.sha256).hexdigest()
        headers["X-Calibre-Web-Signature"] = "sha256={}".format(signature)

    response = requests.post(
        delivery.target,
        data=body,
        headers=headers,
        timeout=settings.timeout,
    )
    response_text = response.text or ""
    if 200 <= response.status_code < 300:
        return True, response.status_code, "Webhook accepted: {}".format(response_text[:200])
    return False, response.status_code, "Webhook returned HTTP {}: {}".format(
        response.status_code, response_text[:500]
    )


def build_email_message(event, recipient, mail_from):
    message = EmailMessage()
    message["From"] = mail_from or "Calibre-Web <noreply@example.com>"
    message["To"] = recipient
    message["Subject"] = event.title
    message["X-Calibre-Web-Event"] = event.event_type
    message["X-Calibre-Web-Event-Id"] = event.event_key
    message.set_content(event.message or event.title, subtype="plain", charset="utf-8")
    return message


def send_email(event, delivery, settings):
    cfg = _get_config()
    mail_from = strip_whitespaces(getattr(cfg, "mail_from", "") or "")

    if int(getattr(cfg, "mail_server_type", 0) or 0) == 1:
        from .services import gmail

        if gmail is None:
            raise RuntimeError("Gmail notification delivery is not available because the Gmail dependencies are not installed")
        message = build_email_message(event, delivery.target, mail_from)
        gmail.send_messsage(getattr(cfg, "mail_gmail_token", {}), message)
        return True, 200, "Gmail message accepted"

    host = strip_whitespaces(getattr(cfg, "mail_server", "") or "")
    if not host or host == constants.DEFAULT_MAIL_SERVER:
        raise RuntimeError("SMTP server is not configured")

    port = _clamped_int(getattr(cfg, "mail_port", 25), 25, 1, 65535)
    encryption = _clamped_int(getattr(cfg, "mail_use_ssl", 0), 0, 0, 2)
    timeout = max(1, int(settings.timeout or 10))
    context = ssl.create_default_context()

    if encryption == 2:
        smtp_client = smtplib.SMTP_SSL(host, port, timeout=timeout, context=context)
    else:
        smtp_client = smtplib.SMTP(host, port, timeout=timeout)

    try:
        if encryption == 1:
            smtp_client.starttls(context=context)
        login_name = strip_whitespaces(getattr(cfg, "mail_login", "") or "")
        password = getattr(cfg, "mail_password_e", "") or ""
        if login_name and password:
            smtp_client.login(login_name, password)
        message = build_email_message(event, delivery.target, mail_from)
        smtp_client.send_message(message)
        return True, 250, "Email accepted by SMTP server"
    finally:
        try:
            smtp_client.quit()
        except Exception:
            try:
                smtp_client.close()
            except Exception:
                pass


def send_delivery(event, delivery, settings):
    if delivery.channel == CHANNEL_EMAIL:
        return send_email(event, delivery, settings)
    if delivery.channel == CHANNEL_WEBHOOK:
        return send_webhook(event, delivery, settings)
    raise ValueError("Unknown notification channel: {}".format(delivery.channel))


def _is_due(delivery, now):
    return delivery.next_retry_at is None or delivery.next_retry_at <= now


def process_delivery(delivery, settings=None, now=None, session=None):
    """Attempt one delivery and persist the attempt and retry state."""
    db_session = session or ub.session
    effective_settings = settings or load_settings()
    current_time = now or utcnow()
    finished_time = None

    delivery.attempts = int(delivery.attempts or 0) + 1
    delivery.status = STATUS_SENDING
    delivery.updated_at = current_time

    attempt = NotificationAttempt(
        delivery_id=delivery.id,
        attempt_number=delivery.attempts,
        success=False,
        started_at=current_time,
    )
    db_session.add(attempt)
    db_session.flush()

    success = False
    response_code = None
    error = ""
    try:
        success, response_code, detail = send_delivery(delivery.event, delivery, effective_settings)
        if not success:
            error = detail or "Delivery failed"
    except Exception as ex:
        success = False
        response_code = None
        error = "{}: {}".format(ex.__class__.__name__, ex)
        log.warning(
            "Notification delivery %s (event %s, channel %s) failed on attempt %s: %s",
            delivery.id,
            delivery.event_id,
            delivery.channel,
            delivery.attempts,
            error,
        )

    finished_time = utcnow()
    attempt.finished_at = finished_time
    attempt.success = bool(success)
    attempt.response_code = response_code
    attempt.error = error[:MAX_ERROR_LENGTH] if error else None

    delivery.response_code = response_code
    delivery.last_error = error[:MAX_ERROR_LENGTH] if error else None
    delivery.updated_at = finished_time

    if success:
        delivery.status = STATUS_SUCCESS
        delivery.delivered_at = finished_time
        delivery.next_retry_at = None
    elif delivery.attempts >= int(delivery.max_attempts or effective_settings.retry_max):
        delivery.status = STATUS_DEAD
        delivery.next_retry_at = None
        log.error(
            "Notification delivery %s (event %s) exhausted %s attempts",
            delivery.id,
            delivery.event_id,
            delivery.attempts,
        )
    else:
        delivery.status = STATUS_RETRYING
        base_delay = max(1, int(effective_settings.retry_interval or 30))
        delay = min(base_delay * (2 ** max(0, delivery.attempts - 1)), 3600)
        delivery.next_retry_at = finished_time + timedelta(seconds=delay)

    db_session.commit()
    return delivery


def refresh_event_status(event, session=None):
    db_session = session or ub.session
    deliveries = list(event.deliveries)
    event.attempts = sum(int(delivery.attempts or 0) for delivery in deliveries)
    errors = [delivery.last_error for delivery in deliveries if delivery.last_error]
    event.last_error = "\n".join(errors)[:MAX_ERROR_LENGTH] if errors else None

    if not deliveries:
        event.status = STATUS_PENDING
    else:
        statuses = {delivery.status for delivery in deliveries}
        if statuses <= {STATUS_SUCCESS}:
            event.status = STATUS_SUCCESS
            event.delivered_at = max(
                (delivery.delivered_at for delivery in deliveries if delivery.delivered_at),
                default=event.delivered_at or utcnow(),
            )
        elif STATUS_SUCCESS in statuses and statuses & {
            STATUS_PENDING,
            STATUS_SENDING,
            STATUS_RETRYING,
        }:
            event.status = STATUS_PARTIAL
        elif statuses <= {STATUS_DEAD, STATUS_FAILED}:
            event.status = STATUS_FAILED
            event.delivered_at = None
        else:
            event.status = STATUS_PENDING

    event.updated_at = utcnow()
    db_session.add(event)
    return event


def dispatch_event(event_id, session=None):
    """Dispatch all due deliveries belonging to one event."""
    own_session = session is None
    db_session = session or ub.session
    try:
        with _dispatch_lock:
            event = (
                db_session.query(NotificationEvent)
                .filter(NotificationEvent.id == event_id)
                .one_or_none()
            )
            if event is None:
                return None

            settings = load_settings()
            now = utcnow()
            for delivery in list(event.deliveries):
                if delivery.status in (STATUS_PENDING, STATUS_RETRYING) and _is_due(delivery, now):
                    process_delivery(delivery, settings=settings, now=now, session=db_session)
                elif delivery.status == STATUS_SENDING and delivery.updated_at < now - timedelta(minutes=5):
                    # Recover a delivery whose process died while sending.
                    delivery.status = STATUS_RETRYING
                    delivery.next_retry_at = now
                    db_session.commit()
                    process_delivery(delivery, settings=settings, now=now, session=db_session)

            refresh_event_status(event, db_session)
            db_session.commit()
            return event
    except Exception:
        db_session.rollback()
        log.exception("Could not dispatch notification event %s", event_id)
        return None
    finally:
        if own_session:
            try:
                ub.session.remove()
            except Exception:
                pass


def process_due_deliveries(now=None, limit=100):
    """Scan and process due retry rows; used by the background scheduler."""
    db_session = ub.session
    processed = 0
    try:
        with _dispatch_lock:
            current_time = now or utcnow()
            stale_cutoff = current_time - timedelta(minutes=5)
            due_filter = or_(
                and_(
                    NotificationDelivery.status.in_([STATUS_PENDING, STATUS_RETRYING]),
                    or_(
                        NotificationDelivery.next_retry_at.is_(None),
                        NotificationDelivery.next_retry_at <= current_time,
                    ),
                ),
                and_(
                    NotificationDelivery.status == STATUS_SENDING,
                    NotificationDelivery.updated_at < stale_cutoff,
                ),
            )
            deliveries = (
                db_session.query(NotificationDelivery)
                .filter(due_filter)
                .order_by(NotificationDelivery.id.asc())
                .limit(limit)
                .all()
            )
            settings = load_settings()
            event_ids = set()
            for delivery in deliveries:
                if delivery.status == STATUS_SENDING:
                    delivery.status = STATUS_RETRYING
                    delivery.next_retry_at = current_time
                    db_session.commit()
                process_delivery(delivery, settings=settings, now=current_time, session=db_session)
                event_ids.add(delivery.event_id)
                processed += 1

            for event_id in event_ids:
                event = (
                    db_session.query(NotificationEvent)
                    .filter(NotificationEvent.id == event_id)
                    .one_or_none()
                )
                if event is not None:
                    refresh_event_status(event, db_session)
            db_session.commit()
    except Exception:
        db_session.rollback()
        log.exception("Notification retry scan failed")
    finally:
        try:
            ub.session.remove()
        except Exception:
            pass
    return processed


def reset_delivery(delivery_id, session=None):
    """Manually reset one delivery and queue it again."""
    db_session = session or ub.session
    delivery = db_session.query(NotificationDelivery).filter(NotificationDelivery.id == delivery_id).one_or_none()
    if delivery is None:
        return None
    delivery.status = STATUS_PENDING
    delivery.attempts = 0
    delivery.next_retry_at = utcnow()
    delivery.last_error = None
    delivery.response_code = None
    delivery.delivered_at = None
    db_session.commit()
    schedule_dispatch(delivery.event_id)
    return delivery


def reset_event(event_id, session=None):
    """Manually retry every non-success delivery of an event."""
    db_session = session or ub.session
    event = db_session.query(NotificationEvent).filter(NotificationEvent.id == event_id).one_or_none()
    if event is None:
        return None
    for delivery in event.deliveries:
        if delivery.status != STATUS_SUCCESS:
            delivery.status = STATUS_PENDING
            delivery.attempts = 0
            delivery.next_retry_at = utcnow()
            delivery.last_error = None
            delivery.response_code = None
            delivery.delivered_at = None
    event.status = STATUS_PENDING
    event.last_error = None
    db_session.commit()
    schedule_dispatch(event.id)
    return event


def register_retry_scheduler(interval_seconds=30):
    """Register the periodic retry scanner with the existing scheduler."""
    try:
        from apscheduler.triggers.interval import IntervalTrigger

        from .services.background_scheduler import BackgroundScheduler
    except Exception as ex:  # pragma: no cover - APScheduler is a required dependency
        log.warning("Notification retry scheduler could not be registered: %s", ex)
        return False

    scheduler = BackgroundScheduler()
    if not scheduler:
        return False
    scheduler.schedule(
        func=process_due_deliveries,
        trigger=IntervalTrigger(seconds=interval_seconds),
        name="notification-retry-dispatcher",
    )
    log.debug("Registered notification retry scheduler every %s seconds", interval_seconds)
    return True
