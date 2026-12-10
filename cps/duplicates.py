# -*- coding: utf-8 -*-

import os

from flask import Blueprint, abort, jsonify, request
from flask_babel import gettext as _

from . import config, helper, logger, ub
from .cw_login import current_user
from .duplicate_service import DuplicateError, DuplicateLibraryService
from .render_template import render_title_template
from .usermanagement import login_required_if_no_ano, user_login_required


duplicates_bp = Blueprint("duplicates", __name__)
log = logger.create()


def _service() -> DuplicateLibraryService:
    calibre_dir = config.config_calibre_dir or ""
    db_path = os.path.join(calibre_dir, "metadata.db")
    if not calibre_dir or not os.path.isfile(db_path):
        abort(503, description=_("Calibre database is not configured"))
    backup_dir = os.path.join(calibre_dir, ".duplicate-backups")
    app_db_path = getattr(ub, "app_DB_path", None) or getattr(config.cli, "settings_path", None)
    return DuplicateLibraryService(
        db_path,
        backup_dir=backup_dir,
        book_root=config.get_book_path(),
        app_db_path=app_db_path,
    )


def _can_view() -> bool:
    return bool(current_user and (current_user.role_admin() or current_user.role_edit()))


def _can_merge() -> bool:
    return bool(
        current_user
        and (
            current_user.role_admin()
            or (current_user.role_edit() and current_user.role_delete_books())
        )
    )


def _payload() -> dict:
    data = request.get_json(silent=True)
    if isinstance(data, dict):
        return data
    return request.form.to_dict()


@duplicates_bp.route("/admin/duplicates", methods=["GET"])
@login_required_if_no_ano
def duplicates_page():
    if not _can_view():
        abort(403)
    service = _service()
    query = (request.args.get("q") or "").strip()
    page = request.args.get("page", default=1, type=int) or 1
    per_page = request.args.get("per_page", default=20, type=int) or 20
    scan = service.scan(page=page, per_page=per_page, query=query)
    operations = service.list_operations(limit=20)
    return render_title_template(
        "duplicates.html",
        title=_("Duplicate Books"),
        page="duplicates",
        scan=scan,
        groups=scan["groups"],
        operations=operations,
        query=query,
        can_merge=_can_merge(),
    )


@duplicates_bp.route("/admin/duplicates/api/operations", methods=["GET"])
@user_login_required
def list_operations():
    if not _can_view():
        abort(403)
    return jsonify({"operations": _service().list_operations(limit=50)})


@duplicates_bp.route("/admin/duplicates/api/compare", methods=["POST"])
@user_login_required
def compare_books():
    if not _can_view():
        abort(403)
    payload = _payload()
    book_ids = payload.get("book_ids") or payload.get("ids") or []
    if isinstance(book_ids, str):
        book_ids = [part.strip() for part in book_ids.split(",") if part.strip()]
    try:
        comparison = _service().get_comparison(book_ids)
    except DuplicateError as exc:
        return jsonify({"success": False, "message": str(exc)}), 400
    return jsonify({"success": True, **comparison})


@duplicates_bp.route("/admin/duplicates/api/merge", methods=["POST"])
@user_login_required
def merge_duplicate_group():
    if not _can_merge():
        abort(403)
    payload = _payload()
    keep_id = payload.get("keep_id") or payload.get("keep")
    source_ids = payload.get("source_ids") or payload.get("sources") or []
    all_ids = payload.get("book_ids") or payload.get("ids") or []
    if isinstance(source_ids, str):
        source_ids = [part.strip() for part in source_ids.split(",") if part.strip()]
    if isinstance(all_ids, str):
        all_ids = [part.strip() for part in all_ids.split(",") if part.strip()]
    if not source_ids and all_ids and keep_id is not None:
        try:
            keep_value = int(keep_id)
        except (TypeError, ValueError):
            keep_value = keep_id
        source_ids = [book_id for book_id in all_ids if int(book_id) != keep_value]

    try:
        operation = _service().merge(
            keep_id,
            source_ids,
            operator=getattr(current_user, "name", "web-user"),
        )
    except DuplicateError as exc:
        log.error_or_exception("Duplicate merge failed: %s", exc)
        return jsonify({"success": False, "message": str(exc)}), 400
    except Exception as exc:  # pragma: no cover - defensive web boundary
        log.error_or_exception("Unexpected duplicate merge error: %s", exc)
        return jsonify({"success": False, "message": _("Merge failed: %(error)s", error=exc)}), 500

    for book_id in [operation["keep_id"], *operation["source_ids"]]:
        try:
            helper.clear_cover_thumbnail_cache(book_id)
        except Exception as exc:  # pragma: no cover - cache cleanup is non-critical
            log.debug("Could not clear cover cache for book %s: %s", book_id, exc)

    try:
        from . import calibre_db

        calibre_db.session.rollback()
    except Exception:
        pass
    return jsonify({"success": True, "operation": operation})


@duplicates_bp.route("/admin/duplicates/api/undo/<operation_id>", methods=["POST"])
@user_login_required
def undo_duplicate_merge(operation_id: str):
    if not _can_merge():
        abort(403)
    try:
        operation = _service().undo(
            operation_id,
            operator=getattr(current_user, "name", "web-user"),
        )
    except DuplicateError as exc:
        return jsonify({"success": False, "message": str(exc)}), 400
    except Exception as exc:  # pragma: no cover - defensive web boundary
        log.error_or_exception("Unexpected duplicate undo error: %s", exc)
        return jsonify({"success": False, "message": _("Undo failed: %(error)s", error=exc)}), 500

    for book_id in [operation.get("keep_id"), *operation.get("source_ids", [])]:
        if book_id is None:
            continue
        try:
            helper.clear_cover_thumbnail_cache(book_id)
        except Exception:
            pass
    try:
        from . import calibre_db

        calibre_db.session.rollback()
    except Exception:
        pass
    return jsonify({"success": True, "operation": operation})
