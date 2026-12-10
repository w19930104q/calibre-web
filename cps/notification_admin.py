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

from functools import wraps
from urllib.parse import urlparse

from flask import Blueprint, abort, flash, redirect, request, url_for
from flask_babel import gettext as _
from sqlalchemy import func
from sqlalchemy.exc import InvalidRequestError, OperationalError

from . import config, notifications, ub
from .cw_login import current_user
from .render_template import render_title_template
from .string_helper import strip_whitespaces
from .usermanagement import user_login_required

notification_admin = Blueprint("notification_admin", __name__, url_prefix="/admin/notifications")


def admin_required(f):
    @wraps(f)
    def decorated_view(*args, **kwargs):
        if not current_user.is_authenticated or not current_user.role_admin():
            abort(403)
        return f(*args, **kwargs)

    return decorated_view


def _valid_webhook_url(value):
    parsed = urlparse(value or "")
    return parsed.scheme.lower() in ("http", "https") and bool(parsed.netloc)


def _parse_int_field(name, default, minimum, maximum):
    try:
        value = int(request.form.get(name, default))
    except (TypeError, ValueError):
        return default
    return max(minimum, min(maximum, value))


def _page_context():
    settings = notifications.load_settings(config)
    recent_events = (
        ub.session.query(notifications.NotificationEvent)
        .order_by(notifications.NotificationEvent.id.desc())
        .limit(50)
        .all()
    )
    failed_delivery_count = (
        ub.session.query(func.count(notifications.NotificationDelivery.id))
        .filter(notifications.NotificationDelivery.status == notifications.STATUS_DEAD)
        .scalar()
        or 0
    )
    return {
        "notification_settings": settings,
        "event_catalog": notifications.EVENT_CATALOG,
        "recent_events": recent_events,
        "failed_delivery_count": failed_delivery_count,
        "webhook_secret_configured": bool(config.config_notification_webhook_secret_e),
        "mail_configured": config.get_mail_server_configured(),
    }


@notification_admin.route("", methods=["GET"])
@user_login_required
@admin_required
def settings_page():
    return render_title_template(
        "notification_edit.html",
        title=_("Event Notifications"),
        page="notifications",
        **_page_context(),
    )


@notification_admin.route("", methods=["POST"])
@user_login_required
@admin_required
def save_settings():
    event_values = request.form.getlist("events")
    selected_events = tuple(
        event_type for event_type in notifications.DEFAULT_EVENT_TYPES if event_type in event_values
    )

    webhook_enabled = request.form.get("notification_webhook_enabled") == "on"
    webhook_url = strip_whitespaces(request.form.get("notification_webhook_url", ""))
    if webhook_enabled and not _valid_webhook_url(webhook_url):
        flash(_("Please enter a valid http(s) webhook URL before enabling the webhook channel."), category="error")
        return settings_page()

    email_enabled = request.form.get("notification_email_enabled") == "on"
    email_recipients = strip_whitespaces(request.form.get("notification_email_recipients", ""))
    if email_enabled and not email_recipients:
        flash(_("Please enter at least one email recipient before enabling email notifications."), category="error")
        return settings_page()

    config.config_notifications_enabled = request.form.get("notification_enabled") == "on"
    config.config_notification_events = ",".join(selected_events)
    config.config_notification_email_enabled = email_enabled
    config.config_notification_email_recipients = email_recipients
    config.config_notification_webhook_enabled = webhook_enabled
    config.config_notification_webhook_url = webhook_url

    webhook_secret = request.form.get("notification_webhook_secret", "")
    if webhook_secret:
        config.config_notification_webhook_secret_e = webhook_secret

    config.config_notification_retry_max = _parse_int_field(
        "notification_retry_max", config.config_notification_retry_max, 1, 20
    )
    config.config_notification_retry_interval = _parse_int_field(
        "notification_retry_interval", config.config_notification_retry_interval, 5, 3600
    )
    config.config_notification_timeout = _parse_int_field(
        "notification_timeout", config.config_notification_timeout, 1, 60
    )

    try:
        config.save()
    except (OperationalError, InvalidRequestError) as exc:
        ub.session.rollback()
        log_error = getattr(exc, "orig", exc)
        flash(_("Oops! Database Error: %(error)s.", error=log_error), category="error")
        return settings_page()

    if request.form.get("action") == "test":
        settings = notifications.load_settings(config)
        event = notifications.emit_test_notification(session=ub.session, settings=settings)
        if event is None:
            flash(
                _("Settings saved, but no test notification could be queued. Enable a channel and select an event configuration."),
                category="warning",
            )
        else:
            flash(_("Settings saved. A test notification was queued and can be inspected in the delivery log below."),
                  category="success")
    else:
        flash(_("Notification settings updated"), category="success")

    return redirect(url_for("notification_admin.settings_page"))


@notification_admin.route("/events/<int:event_id>", methods=["GET"])
@user_login_required
@admin_required
def event_detail(event_id):
    event = ub.session.query(notifications.NotificationEvent).filter(
        notifications.NotificationEvent.id == event_id
    ).one_or_none()
    if event is None:
        abort(404)

    deliveries = (
        ub.session.query(notifications.NotificationDelivery)
        .filter(notifications.NotificationDelivery.event_id == event_id)
        .order_by(notifications.NotificationDelivery.id.asc())
        .all()
    )
    return render_title_template(
        "notification_detail.html",
        title=_("Notification Delivery Details"),
        page="notifications",
        event=event,
        deliveries=deliveries,
        event_catalog=notifications.EVENT_CATALOG,
    )


@notification_admin.route("/events/<int:event_id>/retry", methods=["POST"])
@user_login_required
@admin_required
def retry_event(event_id):
    event = notifications.reset_event(event_id)
    if event is None:
        abort(404)
    flash(_("Notification event %(id)s was queued for retry.", id=event_id), category="success")
    return redirect(request.referrer or url_for("notification_admin.settings_page"))


@notification_admin.route("/deliveries/<int:delivery_id>/retry", methods=["POST"])
@user_login_required
@admin_required
def retry_delivery(delivery_id):
    delivery = notifications.reset_delivery(delivery_id)
    if delivery is None:
        abort(404)
    flash(_("Delivery %(id)s was queued for retry.", id=delivery_id), category="success")
    return redirect(request.referrer or url_for("notification_admin.settings_page"))
