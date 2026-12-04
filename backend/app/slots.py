"""两条常驻数据库连接（slot-1 / slot-2）。

Web 控制台的“在线采集”面板直接复用这两条长连接：
* 连接在进程生命周期内保持，各自持有 PostgreSQL 序列的会话级缓存块，
  因此补录切换后能否在【原连接】上拿到高于批次最大主键的新号，
  正是由 alarm_next_id() 的闸门/重锚协议保证的；
* 每条连接一把线程锁，保证多请求线程不会并发使用同一条 psycopg2 连接。
"""
from __future__ import annotations

import threading
import time
from typing import Any

import psycopg2
from psycopg2.extras import Json

from . import config
from .db import connect


class PersistentSlot:
    def __init__(self, slot_no: int):
        self.slot_no = slot_no
        self.name = f"slot-{slot_no}"
        self._lock = threading.RLock()
        self._conn: psycopg2.extensions.connection | None = None
        self.backend_pid: int | None = None
        self.connected_at: str | None = None
        self.writes = 0
        self.take_numbers = 0
        self.last_id: int | None = None
        self.last_title: str | None = None
        self.last_at: str | None = None
        self.last_error: str | None = None

    # -- 连接管理 -----------------------------------------------------------
    def connect(self) -> psycopg2.extensions.connection:
        with self._lock:
            if self._conn is None or getattr(self._conn, "closed", 0):
                conn = connect()
                with conn.cursor() as cur:
                    cur.execute("SELECT pg_backend_pid()")
                    self.backend_pid = int(cur.fetchone()[0])
                conn.commit()
                self._conn = conn
                self.connected_at = time.strftime("%Y-%m-%dT%H:%M:%S%z")
                self.last_error = None
            return self._conn

    def reconnect(self) -> dict:
        with self._lock:
            self._close_locked()
            self.connect()
            return self.status()

    def _close_locked(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:  # noqa: BLE001
                pass
        self._conn = None
        self.backend_pid = None

    def _drop_on_error(self) -> None:
        with self._lock:
            self._close_locked()

    # -- 状态 ---------------------------------------------------------------
    def status(self) -> dict[str, Any]:
        with self._lock:
            connected = self._conn is not None and not getattr(self._conn, "closed", 0)
            return {
                "slot": self.slot_no,
                "name": self.name,
                "connected": bool(connected),
                "backend_pid": self.backend_pid,
                "connected_at": self.connected_at,
                "writes": self.writes,
                "take_numbers": self.take_numbers,
                "last_id": self.last_id,
                "last_title": self.last_title,
                "last_at": self.last_at,
                "last_error": self.last_error,
            }

    # -- 业务动作 -----------------------------------------------------------
    def write_alarm(self, title: str, severity: str = "info",
                    payload: dict | None = None) -> dict[str, Any]:
        """在本条常驻连接上写入一条在线告警，编号由带缓存序列经闸门函数发出。"""
        title = (title or f"在线告警-{self.name}").strip()[:500]
        severity = severity if severity in config.SEVERITIES else "info"
        with self._lock:
            conn = self.connect()
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        "INSERT INTO alarms "
                        "(id, source, title, severity, alarm_time, payload, writer_slot) "
                        "VALUES (alarm_next_id(), 'online', %s, %s, now(), %s, %s) "
                        "RETURNING id, alarm_time",
                        (title, severity, Json(payload or {}), self.name),
                    )
                    new_id, alarm_time = cur.fetchone()
                conn.commit()
            except Exception as exc:
                try:
                    conn.rollback()
                except Exception:  # noqa: BLE001
                    pass
                self.last_error = f"{type(exc).__name__}: {exc}"
                self._drop_on_error()
                raise
            self.writes += 1
            self.last_id = int(new_id)
            self.last_title = title
            self.last_at = alarm_time.isoformat() if hasattr(alarm_time, "isoformat") else str(alarm_time)
            self.last_error = None
            return {
                "slot": self.slot_no,
                "name": self.name,
                "id": int(new_id),
                "title": title,
                "severity": severity,
                "alarm_time": self.last_at,
                "backend_pid": self.backend_pid,
            }

    def take_number(self) -> dict[str, Any]:
        """只取号不写入（演示序列发号与跳号；取走的号形成空档）。"""
        with self._lock:
            conn = self.connect()
            try:
                with conn.cursor() as cur:
                    cur.execute("SELECT alarm_next_id()")
                    new_id = int(cur.fetchone()[0])
                conn.commit()
            except Exception as exc:
                try:
                    conn.rollback()
                except Exception:  # noqa: BLE001
                    pass
                self.last_error = f"{type(exc).__name__}: {exc}"
                self._drop_on_error()
                raise
            self.take_numbers += 1
            self.last_id = new_id
            self.last_at = time.strftime("%Y-%m-%dT%H:%M:%S%z")
            self.last_error = None
            return {"slot": self.slot_no, "name": self.name, "id": new_id,
                    "backend_pid": self.backend_pid}


class SlotManager:
    """持有且仅持有两条常驻连接。"""

    def __init__(self) -> None:
        self.slots = [PersistentSlot(1), PersistentSlot(2)]

    def get(self, slot_no: int) -> PersistentSlot:
        if slot_no not in (1, 2):
            raise KeyError(slot_no)
        return self.slots[slot_no - 1]

    def status_all(self) -> list[dict]:
        return [s.status() for s in self.slots]

    def ensure_started(self) -> None:
        for slot in self.slots:
            try:
                slot.connect()
            except Exception:  # noqa: BLE001 - 页面状态接口会展示未连接/错误
                pass


manager = SlotManager()
