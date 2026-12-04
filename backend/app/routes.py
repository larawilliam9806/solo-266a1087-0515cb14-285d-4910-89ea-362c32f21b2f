"""HTTP 路由：补录批次 API、告警查询、两条常驻连接控制台、序列状态、页面。"""
from __future__ import annotations

from flask import Blueprint, jsonify, render_template, request

from . import services
from .slots import manager

bp = Blueprint("main", __name__)


def _json_body() -> dict:
    data = request.get_json(silent=True)
    if data is None:
        # 兼容表单 / 空 body
        data = {}
    if not isinstance(data, dict):
        return {}
    return data


@bp.get("/")
def index():
    return render_template("index.html")


@bp.get("/api/health")
def health():
    try:
        return jsonify({"ok": True, **services.health()})
    except Exception as exc:  # noqa: BLE001
        return jsonify({"ok": False, "error": str(exc)}), 503


@bp.get("/api/sequence")
def sequence_status():
    try:
        return jsonify({"ok": True, **services.sequence_status()})
    except Exception as exc:  # noqa: BLE001
        return jsonify({"ok": False, "error": str(exc)}), 503


@bp.get("/api/alarms")
def list_alarms():
    limit = request.args.get("limit", default=50, type=int)
    source = request.args.get("source")
    slot = request.args.get("slot")
    return jsonify({"ok": True, "items": services.list_alarms(limit, source, slot)})


@bp.get("/api/alarms/<int:alarm_id>")
def get_alarm(alarm_id: int):
    alarm = services.get_alarm(alarm_id)
    if alarm is None:
        return jsonify({"ok": False, "error": f"告警编号 {alarm_id} 不存在"}), 404
    return jsonify({"ok": True, "item": alarm})


# ---------------------------------------------------------------------------
# 补录批次
# ---------------------------------------------------------------------------

@bp.post("/api/batches")
def create_batch():
    data = _json_body()
    try:
        batch = services.create_batch(data)
    except services.BatchValidationError as exc:
        return jsonify({"ok": False, "error": "validation_failed",
                        "problems": exc.problems}), 400
    except services.BatchConflictError as exc:
        return jsonify({"ok": False, "error": "conflict",
                        "message": str(exc),
                        "collision_ids": exc.collision_ids}), 409
    return jsonify({"ok": True, "batch": batch}), 201


@bp.get("/api/batches")
def list_batches():
    limit = request.args.get("limit", default=50, type=int)
    return jsonify({"ok": True, "items": services.list_batches(limit)})


@bp.get("/api/batches/<uuid:batch_id>")
def get_batch(batch_id):
    batch = services.get_batch(str(batch_id))
    if batch is None:
        return jsonify({"ok": False, "error": "批次不存在"}), 404
    return jsonify({"ok": True, "batch": batch})


@bp.post("/api/batches/<uuid:batch_id>/check")
def check_batch(batch_id):
    try:
        report = services.check_batch(str(batch_id))
    except KeyError:
        return jsonify({"ok": False, "error": "批次不存在"}), 404
    return jsonify({"ok": True, "report": report, "batch": services.get_batch(str(batch_id))})


@bp.post("/api/batches/<uuid:batch_id>/commit")
def commit_batch(batch_id):
    try:
        batch = services.commit_batch(str(batch_id))
    except KeyError:
        return jsonify({"ok": False, "error": "批次不存在"}), 404
    except services.BatchValidationError as exc:
        return jsonify({"ok": False, "error": "validation_failed",
                        "problems": exc.problems}), 400
    except services.BatchConflictError as exc:
        return jsonify({"ok": False, "error": "conflict",
                        "message": str(exc),
                        "collision_ids": exc.collision_ids,
                        "batch": services.get_batch(str(batch_id))}), 409
    except services.BatchCommitError as exc:
        return jsonify({"ok": False, "error": "commit_failed",
                        "message": str(exc),
                        "batch": services.get_batch(str(batch_id))}), 500
    return jsonify({"ok": True, "batch": batch})


# ---------------------------------------------------------------------------
# 两条常驻连接的在线采集控制台
# ---------------------------------------------------------------------------

@bp.get("/api/online/slots")
def slot_status():
    return jsonify({"ok": True, "slots": manager.status_all()})


@bp.post("/api/online/slots/<int:slot_no>/write")
def slot_write(slot_no: int):
    if slot_no not in (1, 2):
        return jsonify({"ok": False, "error": "slot 仅支持 1 或 2"}), 404
    data = _json_body()
    try:
        result = manager.get(slot_no).write_alarm(
            title=data.get("title") or "",
            severity=data.get("severity") or "info",
            payload=data.get("payload") if isinstance(data.get("payload"), dict) else None,
        )
    except Exception as exc:  # noqa: BLE001 - 连接/写入错误透传给页面
        return jsonify({"ok": False, "error": "write_failed", "message": str(exc),
                        "slot": manager.get(slot_no).status()}), 502
    return jsonify({"ok": True, "result": result, "slots": manager.status_all()})


@bp.post("/api/online/slots/<int:slot_no>/next")
def slot_next(slot_no: int):
    if slot_no not in (1, 2):
        return jsonify({"ok": False, "error": "slot 仅支持 1 或 2"}), 404
    try:
        result = manager.get(slot_no).take_number()
    except Exception as exc:  # noqa: BLE001
        return jsonify({"ok": False, "error": "next_failed", "message": str(exc),
                        "slot": manager.get(slot_no).status()}), 502
    return jsonify({"ok": True, "result": result, "slots": manager.status_all()})


@bp.post("/api/online/slots/<int:slot_no>/reconnect")
def slot_reconnect(slot_no: int):
    if slot_no not in (1, 2):
        return jsonify({"ok": False, "error": "slot 仅支持 1 或 2"}), 404
    try:
        status = manager.get(slot_no).reconnect()
    except Exception as exc:  # noqa: BLE001
        return jsonify({"ok": False, "error": "reconnect_failed", "message": str(exc)}), 502
    return jsonify({"ok": True, "slot": status, "slots": manager.status_all()})
