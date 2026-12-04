"""补录批次与告警的业务逻辑。

关键不变量：
* 一个批次的所有历史告警在【单个事务】内插入；任何撞号/写入失败 → 整体回滚，
  批次表状态落为 rolled_back/failed，已提交的在线告警不受影响。
* 提交事务内只写历史行与高水位闸门 ``alarm_seq_gate.floor_id``（均为事务表，
  可原子回滚），【不调用 setval】——序列推进是非事务性的，放在事务内会在
  提交中断时泄漏近 BIGINT 上限的巨型位置。
* 批次 COMMIT 成功后，才在独立短事务里最佳努力地把序列前锚到新闸门水位；
  即使该前锚失败，``alarm_next_id()`` 的闸门重锚/事故自愈协议仍保证
  所有旧连接接下来的新号高于历次成功补录的最大原号。
"""
from __future__ import annotations

import json
import logging
import uuid
from datetime import datetime, timezone
from typing import Any

import psycopg2
from psycopg2.extras import Json, RealDictCursor

from . import config
from .db import connect, get_conn, jsonable_row

logger = logging.getLogger("alarm-backfill")


class BatchValidationError(Exception):
    """提交内容本身不合法（HTTP 400）。"""

    def __init__(self, problems: list[dict[str, Any]]):
        self.problems = problems
        super().__init__(f"批次校验失败：{len(problems)} 个问题")


class BatchConflictError(Exception):
    """入库时撞号或约束冲突，整批已回滚（HTTP 409）。"""

    def __init__(self, message: str, collision_ids: list[int] | None = None):
        self.collision_ids = collision_ids or []
        super().__init__(message)


class BatchCommitError(Exception):
    """入库时发生非冲突写入失败，整批已回滚（HTTP 500）。"""


# ---------------------------------------------------------------------------
# 校验 / 规范化
# ---------------------------------------------------------------------------

def _parse_alarm_time(value: Any, index: int) -> datetime:
    if value is None or value == "":
        return datetime.now(timezone.utc)
    if isinstance(value, datetime):
        return value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)
    if isinstance(value, bool):
        raise ValueError("alarm_time 不能是布尔值")
    if isinstance(value, (int, float)):
        # 数字按 epoch 秒处理；大于 1e12 视为毫秒
        ts = float(value) / 1000.0 if abs(value) > 1e12 else float(value)
        return datetime.fromtimestamp(ts, tz=timezone.utc)
    text = str(value).strip()
    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(f"alarm_time 无法解析: {text!r}") from exc
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


def normalize_item(raw: Any, index: int, seen_ids: set[int]) -> tuple[dict | None, list[dict]]:
    """把一条原始告警规范化为可入库行；返回 (row, problems)。"""
    problems: list[dict] = []
    where = {"index": index}

    if not isinstance(raw, dict):
        return None, [{**where, "field": "item", "message": "条目必须是对象"}]

    raw_id = raw.get("id") or raw.get("alarm_id")
    alarm_id: int | None = None
    if isinstance(raw_id, bool):
        problems.append({**where, "field": "id", "message": "告警编号不能是布尔值"})
    elif isinstance(raw_id, int):
        alarm_id = raw_id
    elif isinstance(raw_id, float) and raw_id.is_integer():
        alarm_id = int(raw_id)
    elif isinstance(raw_id, str) and raw_id.strip().lstrip("-").isdigit():
        alarm_id = int(raw_id.strip())
    else:
        problems.append({**where, "field": "id", "message": f"缺少合法的原主键 id: {raw_id!r}"})

    if alarm_id is not None:
        if alarm_id < 1 or alarm_id > 9223372036854775807:
            problems.append({**where, "field": "id", "message": f"编号超出 BIGINT 范围: {alarm_id}"})
            alarm_id = None
        elif alarm_id in seen_ids:
            problems.append({**where, "field": "id", "message": f"批次内编号重复: {alarm_id}"})

    title = raw.get("title")
    if not isinstance(title, str) or not title.strip():
        problems.append({**where, "field": "title", "message": "title 不能为空字符串"})
        title = title if isinstance(title, str) else ""
    elif len(title.strip()) > 500:
        problems.append({**where, "field": "title", "message": "title 长度不能超过 500"})

    severity = raw.get("severity") or "info"
    if severity not in config.SEVERITIES:
        problems.append({
            **where, "field": "severity",
            "message": f"severity 必须是 {list(config.SEVERITIES)} 之一，收到 {severity!r}",
        })
        severity = "info"

    try:
        alarm_time = _parse_alarm_time(raw.get("alarm_time"), index)
    except ValueError as exc:
        alarm_time = datetime.now(timezone.utc)
        problems.append({**where, "field": "alarm_time", "message": str(exc)})

    payload = raw.get("payload") if raw.get("payload") is not None else {}
    if not isinstance(payload, dict):
        problems.append({**where, "field": "payload", "message": "payload 必须是 JSON 对象"})
        payload = {}

    if alarm_id is not None:
        seen_ids.add(alarm_id)

    if problems:
        return None, problems

    return {
        "alarm_id": alarm_id,
        "title": title.strip(),
        "severity": severity,
        "alarm_time": alarm_time,
        "payload": payload,
    }, []


def normalize_batch_items(items: Any) -> list[dict]:
    if not isinstance(items, list) or not items:
        raise BatchValidationError([{"field": "items", "message": "items 必须是非空数组"}])
    if len(items) > 10000:
        raise BatchValidationError([{"field": "items", "message": "单批最多 10000 条"}])
    clean: list[dict] = []
    problems: list[dict] = []
    seen: set[int] = set()
    for idx, raw in enumerate(items):
        row, probs = normalize_item(raw, idx, seen)
        problems.extend(probs)
        if row is not None:
            clean.append(row)
    if problems:
        raise BatchValidationError(problems)
    return clean


# ---------------------------------------------------------------------------
# 批次读写
# ---------------------------------------------------------------------------

def _batch_to_dict(row: dict | None, items: list[dict] | None = None) -> dict | None:
    if row is None:
        return None
    data = jsonable_row(dict(row))
    if items is not None:
        data["items"] = [jsonable_row(it) for it in items]
    return data


def get_batch(batch_id: str) -> dict | None:
    with get_conn() as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute("SELECT * FROM backfill_batches WHERE id = %s", (batch_id,))
        batch = cur.fetchone()
        if batch is None:
            return None
        cur.execute(
            "SELECT alarm_id, title, severity, alarm_time, payload "
            "FROM backfill_items WHERE batch_id = %s ORDER BY alarm_id",
            (batch_id,),
        )
        items = cur.fetchall()
    return _batch_to_dict(batch, items)


def list_batches(limit: int = 50) -> list[dict]:
    with get_conn() as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(
            "SELECT id, batch_no, submitted_by, status, item_count, valid_count, "
            "min_id, max_id, error, created_at, checked_at, committed_at "
            "FROM backfill_batches ORDER BY created_at DESC LIMIT %s",
            (limit,),
        )
        return [jsonable_row(dict(r)) for r in cur.fetchall()]


def create_batch(payload: dict) -> dict:
    """规范化并暂存一个批次（status=received）。结构不合法直接 400，不落库。"""
    items = normalize_batch_items(payload.get("items"))
    batch_no = (payload.get("batch_no") or "").strip() or (
        f"B{datetime.now().strftime('%Y%m%d%H%M%S')}-{uuid.uuid4().hex[:8]}"
    )
    if len(batch_no) > 120:
        raise BatchValidationError([{"field": "batch_no", "message": "batch_no 长度不能超过 120"}])
    submitted_by = (payload.get("submitted_by") or "web").strip()[:64]

    min_id = min(it["alarm_id"] for it in items)
    max_id = max(it["alarm_id"] for it in items)

    try:
        with get_conn() as conn, conn.cursor() as cur:
            cur.execute(
                "INSERT INTO backfill_batches "
                "(batch_no, submitted_by, status, item_count, min_id, max_id) "
                "VALUES (%s, %s, 'received', %s, %s, %s) RETURNING id",
                (batch_no, submitted_by, len(items), min_id, max_id),
            )
            batch_id = cur.fetchone()[0]
            cur.executemany(
                "INSERT INTO backfill_items "
                "(batch_id, alarm_id, title, severity, alarm_time, payload) "
                "VALUES (%s, %s, %s, %s, %s, %s)",
                [
                    (
                        batch_id,
                        it["alarm_id"],
                        it["title"],
                        it["severity"],
                        it["alarm_time"],
                        Json(it["payload"]),
                    )
                    for it in items
                ],
            )
    except psycopg2.errors.UniqueViolation as exc:
        # batch_no 唯一冲突
        raise BatchConflictError(f"批次号已存在: {batch_no}") from exc

    return get_batch(str(batch_id))  # type: ignore[return-value]


def check_batch(batch_id: str) -> dict:
    """核对：把暂存明细与 alarms 现有主键比对，产出报告（不加锁、不阻塞在线写入）。"""
    batch = get_batch(batch_id)
    if batch is None:
        raise KeyError(batch_id)

    with get_conn() as conn, conn.cursor() as cur:
        cur.execute("SELECT alarm_id FROM backfill_items WHERE batch_id = %s ORDER BY alarm_id",
                    (batch_id,))
        ids = [r[0] for r in cur.fetchall()]
        collisions: list[int] = []
        if ids:
            cur.execute("SELECT id FROM alarms WHERE id = ANY(%s) ORDER BY id", (ids,))
            collisions = [r[0] for r in cur.fetchall()]
        report = {
            "checked_at": datetime.now(timezone.utc).isoformat(),
            "item_count": len(ids),
            "collision_ids": collisions,
            "valid": not collisions,
            "message": (
                f"核对通过：{len(ids)} 条均无主键冲突"
                if not collisions
                else f"发现 {len(collisions)} 个撞号编号: {collisions[:20]}"
            ),
        }
        cur.execute(
            "UPDATE backfill_batches SET status = 'checked', check_report = %s, "
            "checked_at = now(), error = NULL WHERE id = %s",
            (Json(report), batch_id),
        )
    return report


def _mark_batch_terminal(batch_id: str, status: str, error: str) -> None:
    """在独立事务里把批次终态落库（主事务回滚后仍可在页面看到失败原因）。"""
    try:
        with get_conn() as conn, conn.cursor() as cur:
            cur.execute(
                "UPDATE backfill_batches SET status = %s, error = %s WHERE id = %s",
                (status, error[:2000], batch_id),
            )
    except Exception:  # noqa: BLE001 - 状态落库失败不应掩盖原始异常
        pass


def _anchor_sequence_after_commit(new_floor: int, batch_id: str) -> dict[str, Any]:
    """批次成功 COMMIT 后，最佳努力地把共享序列前锚到新闸门水位。

    为什么不能放在提交事务里：PostgreSQL 的序列推进（nextval/setval）是
    【非事务性】的——事务回滚、连接中断或进程被杀都不会撤销已经生效的
    setval。旧实现把 ``setval(seq, 批次最大原号)`` 放在补录事务内，
    近 BIGINT 上限的批次一旦在 setval 之后、COMMIT 之前中断，批次行与
    闸门随事务回滚，序列却永久停在接近 MAXVALUE 的位置，在线发号随即
    耗尽。现在提交事务只写批次行 + 闸门（都是事务表，原子回滚），
    序列前锚移到 COMMIT 成功之后：

    * 此时批次已 durable，闸门 floor 已持久化，前锚到 new_floor 是
      合法切换，即使随后进程死亡也与“成功补录”状态一致；
    * 本步骤失败也不影响入库结果——``alarm_next_id()`` 的闸门/重锚
      协议会在第一次在线取号时把任意旧会话重新锚到 floor 之上；
    * 与在线发号共用同一把咨询锁，保持切换线性化。
    """
    try:
        with get_conn() as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT pg_advisory_xact_lock(%s)", (config.SEQ_SWITCH_LOCK_KEY,))
            cur.execute(
                "SELECT setval('alarm_id_seq', "
                "GREATEST((SELECT last_value FROM alarm_id_seq), %s), true) AS pos",
                (new_floor,),
            )
            seq_pos = int(cur.fetchone()["pos"])
            cur.execute(
                "UPDATE backfill_batches "
                "SET check_report = check_report || %s::jsonb WHERE id = %s",
                (json.dumps({"sequence_position": seq_pos}, ensure_ascii=False), batch_id),
            )
        return {"sequence_position": seq_pos}
    except Exception as exc:  # noqa: BLE001 - 锚定失败不得把已成功的提交变成失败
        logger.warning(
            "批次 %s 提交后序列前锚失败（不影响入库，闸门协议兜底）: %s: %s",
            batch_id, type(exc).__name__, exc,
        )
        return {"sequence_position": None, "anchor_error": f"{type(exc).__name__}: {exc}"}


def repair_sequence() -> dict[str, Any]:
    """调用 SQL 修复函数，对被旧版本泄漏 setval 污染的序列做一次保守回锚。"""
    with get_conn() as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute("SELECT * FROM alarm_repair_sequence()")
        row = cur.fetchone()
    return jsonable_row(dict(row)) if row else {}


def commit_batch(batch_id: str) -> dict:
    """原子入库：整批历史告警 + 闸门高水位更新在同一事务内提交。

    序列前锚在 COMMIT 成功后的独立短事务中最佳努力执行（见
    ``_anchor_sequence_after_commit``），因此提交中断/失败不会移动序列。

    成功返回最新批次；撞号抛 BatchConflictError(409)，其它失败抛 BatchCommitError(500)。
    任何失败都保证 alarms 中没有本批任何一行。
    """
    batch = get_batch(batch_id)
    if batch is None:
        raise KeyError(batch_id)
    if batch["status"] == "committed":
        return batch  # 幂等：已成功入库的批次直接返回

    items = batch["items"]
    if not items:
        raise BatchValidationError([{"field": "items", "message": "批次没有明细，无法入库"}])

    max_id = max(int(it["alarm_id"]) for it in items)
    min_id = min(int(it["alarm_id"]) for it in items)

    conn = connect()
    try:
        with conn.cursor() as cur:
            # 与在线发号 alarm_next_id() 共用同一把咨询锁：切换期间在线取号短暂等待，
            # 反过来，正在进行的在线写入事务也会让本次切换短暂等待。
            cur.execute("SELECT pg_advisory_xact_lock(%s)", (config.SEQ_SWITCH_LOCK_KEY,))

            # 锁内再做一次撞号预检，给出可读错误（真正的保证仍是下面的 PK 约束）。
            ids = [int(it["alarm_id"]) for it in items]
            cur.execute("SELECT id FROM alarms WHERE id = ANY(%s)", (ids,))
            collisions = [r[0] for r in cur.fetchall()]
            if collisions:
                raise BatchConflictError(
                    f"撞号 {len(collisions)} 个，整批 {len(items)} 条已回滚",
                    collision_ids=collisions,
                )

            cur.executemany(
                "INSERT INTO alarms "
                "(id, source, title, severity, alarm_time, payload, batch_id) "
                "VALUES (%s, 'history', %s, %s, %s, %s, %s)",
                [
                    (
                        int(it["alarm_id"]),
                        it["title"],
                        it["severity"],
                        it["alarm_time"],  # ISO 字符串，可直接 cast 为 timestamptz
                        Json(it.get("payload") or {}),
                        batch_id,
                    )
                    for it in items
                ],
            )

            # 注意：这里【绝不】调用 setval/nextval 推进序列。序列推进是非
            # 事务性的，放在本事务内会在“setval 之后、COMMIT 之前中断/失败”
            # 时泄漏巨型位置（近 BIGINT 上限批次会耗尽在线号段）。
            # 序列切换完全由持久化的闸门 floor + alarm_next_id() 重锚协议
            # 保证；提交成功后再做一次最佳努力前锚（见事务外的
            # _anchor_sequence_after_commit）。

            # 高水位闸门单调推进：floor 取“历史所有成功批次最大主键”的最大值，
            # 因此即使后续补录的批次原号较小，旧连接的新号也仍高于本次（及历次）批次最大号。
            cur.execute("SELECT floor_id FROM alarm_seq_gate WHERE id = 1")
            old_floor = int(cur.fetchone()[0] or 0)
            new_floor = max(old_floor, max_id)
            cur.execute(
                "UPDATE alarm_seq_gate SET floor_id = %s, epoch = epoch + 1, "
                "updated_at = now() WHERE id = 1",
                (new_floor,),
            )

            report = {
                "committed_at": datetime.now(timezone.utc).isoformat(),
                "item_count": len(items),
                "min_id": min_id,
                "max_id": max_id,
                "gate_floor": new_floor,
                "switch": "gate-floor + alarm_next_id() re-anchor (post-commit seq anchor)",
            }
            cur.execute(
                "UPDATE backfill_batches SET status = 'committed', valid_count = %s, "
                "min_id = %s, max_id = %s, check_report = check_report || %s::jsonb, "
                "error = NULL, committed_at = now() WHERE id = %s",
                (len(items), min_id, max_id, json.dumps(report, ensure_ascii=False), batch_id),
            )
        conn.commit()
    except BatchConflictError as exc:
        conn.rollback()
        conn.close()
        _mark_batch_terminal(batch_id, "rolled_back", str(exc))
        raise
    except psycopg2.errors.UniqueViolation as exc:
        # 并发提交竞态：预检未见到对方未提交行，这里由主键约束兜底。
        conn.rollback()
        conn.close()
        msg = f"主键冲突，整批已回滚: {exc.diag.message_detail or exc}"
        collision = _extract_collision_from_diag(exc)
        _mark_batch_terminal(batch_id, "rolled_back", msg)
        raise BatchConflictError(msg, collision) from exc
    except Exception as exc:  # noqa: BLE001 - 任何写入失败都必须整批回滚
        conn.rollback()
        conn.close()
        _mark_batch_terminal(batch_id, "failed", f"{type(exc).__name__}: {exc}")
        raise BatchCommitError(f"批次写入失败，整批已回滚: {exc}") from exc
    else:
        conn.close()
        # 批次已原子提交（历史行 + 闸门均 durable）：此后才允许前锚共享序列。
        # 失败/中断的提交永远走不到这里，因此失败批次的原号不可能耗掉在线号段。
        _anchor_sequence_after_commit(new_floor, batch_id)

    return get_batch(batch_id)  # type: ignore[return-value]


def _extract_collision_from_diag(exc: psycopg2.errors.UniqueViolation) -> list[int]:
    detail = getattr(exc.diag, "message_detail", "") or ""
    # 形如: Key (id)=(50001) already exists.
    import re

    m = re.search(r"\((?:id|alarm_id)\)=\((\d+)\)", detail)
    return [int(m.group(1))] if m else []


# ---------------------------------------------------------------------------
# 告警查询 / 序列状态
# ---------------------------------------------------------------------------

def get_alarm(alarm_id: int) -> dict | None:
    with get_conn() as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute("SELECT * FROM alarms WHERE id = %s", (alarm_id,))
        row = cur.fetchone()
    return jsonable_row(dict(row)) if row else None


def list_alarms(limit: int = 50, source: str | None = None, slot: str | None = None) -> list[dict]:
    limit = max(1, min(int(limit), 200))
    sql = "SELECT * FROM alarms WHERE 1=1"
    params: list[Any] = []
    if source in ("history", "online"):
        sql += " AND source = %s"
        params.append(source)
    if slot:
        sql += " AND writer_slot = %s"
        params.append(slot)
    sql += " ORDER BY id DESC LIMIT %s"
    params.append(limit)
    with get_conn() as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(sql, params)
        return [jsonable_row(dict(r)) for r in cur.fetchall()]


def sequence_status() -> dict:
    with get_conn() as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(
            "SELECT sequencename, cache_size, last_value, start_value, increment_by "
            "FROM pg_sequences WHERE schemaname = 'public' AND sequencename = 'alarm_id_seq'"
        )
        seq = cur.fetchone()
        cur.execute("SELECT floor_id, epoch, updated_at FROM alarm_seq_gate WHERE id = 1")
        gate = cur.fetchone()
        cur.execute("SELECT count(*) AS total, "
                    "count(*) FILTER (WHERE source='history') AS history_count, "
                    "count(*) FILTER (WHERE source='online') AS online_count "
                    "FROM alarms")
        counts = cur.fetchone()
    return {
        "sequence": jsonable_row(dict(seq)) if seq else None,
        "gate": jsonable_row(dict(gate)) if gate else None,
        "counts": jsonable_row(dict(counts)) if counts else None,
    }


def health() -> dict:
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute("SELECT 1")
        cur.fetchone()
    return {"status": "ok", "db": "ok"}
