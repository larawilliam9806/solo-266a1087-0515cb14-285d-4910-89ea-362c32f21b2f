"""数据库连接与 schema 引导。

- 短事务：:func:`get_conn` 给出一条连接，调用方负责 commit/rollback/close。
- 常驻连接：:mod:`app.slots` 中的两条槽位连接长期持有、跨请求复用。
"""
from __future__ import annotations

import contextlib
import os
import time
from datetime import datetime
from decimal import Decimal
from uuid import UUID

import psycopg2
from psycopg2.extras import RealDictCursor

from . import config

SCHEMA_PATH = os.path.join(os.path.dirname(__file__), "schema.sql")


def connect(dsn: str | None = None) -> psycopg2.extensions.connection:
    """建立一条新的 PostgreSQL 连接（默认非自动提交，事务由调用方控制）。"""
    conn = psycopg2.connect(dsn or config.DATABASE_URL)
    conn.autocommit = False
    return conn


@contextlib.contextmanager
def get_conn(dsn: str | None = None):
    """短连接上下文：正常退出提交，异常回滚，最终关闭。"""
    conn = connect(dsn)
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def query_all(sql: str, params=None, dsn: str | None = None) -> list[dict]:
    with get_conn(dsn) as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(sql, params)
        return [dict(row) for row in cur.fetchall()]


def query_one(sql: str, params=None, dsn: str | None = None) -> dict | None:
    with get_conn(dsn) as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(sql, params)
        row = cur.fetchone()
        return dict(row) if row else None


def execute(sql: str, params=None, dsn: str | None = None) -> int:
    with get_conn(dsn) as conn, conn.cursor() as cur:
        cur.execute(sql, params)
        return cur.rowcount


def load_schema_sql() -> str:
    with open(SCHEMA_PATH, "r", encoding="utf-8") as fh:
        return fh.read()


def ensure_schema(retries: int | None = None, interval: float | None = None) -> None:
    """幂等执行 schema.sql；数据库尚未就绪时短暂重试（容器启动竞态）。"""
    retries = config.SCHEMA_RETRIES if retries is None else retries
    interval = config.SCHEMA_RETRY_INTERVAL if interval is None else interval
    sql = load_schema_sql()
    last_error: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            conn = connect()
            try:
                with conn.cursor() as cur:
                    cur.execute(sql)
                conn.commit()
            finally:
                conn.close()
            return
        except Exception as exc:  # noqa: BLE001 - 启动期需要重试所有连接类错误
            last_error = exc
            if attempt == retries:
                break
            time.sleep(interval)
    raise RuntimeError(f"schema 初始化失败（重试 {retries} 次）: {last_error}")


def to_jsonable(value):
    """把查询结果里的 PG 类型转成 JSON 可序列化类型。"""
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, Decimal):
        return int(value) if value == value.to_integral_value() else float(value)
    if isinstance(value, dict):
        return {k: to_jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [to_jsonable(v) for v in value]
    return value


def jsonable_row(row: dict | None) -> dict | None:
    return to_jsonable(row) if row is not None else None
