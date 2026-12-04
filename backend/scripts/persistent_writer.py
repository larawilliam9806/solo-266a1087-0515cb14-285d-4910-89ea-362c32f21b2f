#!/usr/bin/env python3
"""单条常驻连接的在线采集器（命令行版 slot）。

进程内只建立一条 PostgreSQL 连接并全程复用 —— 该后端会话会持有
alarm_id_seq 的 CACHE 20 号段，因此最适合用来观察“常驻连接 + 带缓存序列”
以及补录切换后旧连接如何经 alarm_next_id() 自动越过批次最大主键。

示例：
  export DATABASE_URL=postgresql://alarm:alarmpass@127.0.0.1:5432/alarmdb
  python persistent_writer.py --slot 1 status
  python persistent_writer.py --slot 1 next --n 5          # 只取号不写入（观察跳号）
  python persistent_writer.py --slot 1 write --n 3        # 连续写 3 条新告警
  python persistent_writer.py --slot 2 write --title "第二条连接的告警"
"""
from __future__ import annotations

import argparse
import os
import sys
import time

import psycopg2
from psycopg2.extras import Json

DEFAULT_DSN = os.environ.get(
    "DATABASE_URL", "postgresql://alarm:alarmpass@127.0.0.1:5432/alarmdb"
)


def connect(dsn: str) -> psycopg2.extensions.connection:
    conn = psycopg2.connect(dsn)
    conn.autocommit = False
    return conn


def show_status(conn, slot: str) -> None:
    with conn.cursor() as cur:
        cur.execute("SELECT pg_backend_pid()")
        pid = cur.fetchone()[0]
        cur.execute(
            "SELECT last_value, cache_size FROM pg_sequences "
            "WHERE schemaname='public' AND sequencename='alarm_id_seq'"
        )
        seq = cur.fetchone()
        cur.execute("SELECT floor_id, epoch FROM alarm_seq_gate WHERE id=1")
        gate = cur.fetchone()
    print(f"[slot={slot}] connected, backend_pid={pid}")
    if seq:
        print(f"[slot={slot}] sequence last_value={seq[0]} cache_size={seq[1]}")
    if gate:
        print(f"[slot={slot}] gate floor_id={gate[0]} epoch={gate[1]}")


def take_numbers(conn, slot: str, n: int) -> list[int]:
    ids: list[int] = []
    for i in range(n):
        with conn.cursor() as cur:
            cur.execute("SELECT alarm_next_id()")
            new_id = int(cur.fetchone()[0])
        conn.commit()
        ids.append(new_id)
        print(f"[slot={slot}] nextval via alarm_next_id() #{i + 1}/{n} -> {new_id}")
    return ids


def write_alarms(conn, slot: str, n: int, title: str | None, severity: str) -> list[int]:
    ids: list[int] = []
    for i in range(n):
        t = title or f"CLI在线告警-{slot}-{time.strftime('%H%M%S')}-{i + 1}"
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO alarms (id, source, title, severity, alarm_time, payload, writer_slot) "
                "VALUES (alarm_next_id(), 'online', %s, %s, now(), %s, %s) "
                "RETURNING id",
                (t, severity, Json({"cli": True, "slot": slot, "seq": i + 1}), f"cli-{slot}"),
            )
            new_id = int(cur.fetchone()[0])
        conn.commit()
        ids.append(new_id)
        print(f"[slot={slot}] wrote alarm #{new_id}  title={t}")
    return ids


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="常驻连接在线采集器")
    parser.add_argument("--dsn", default=DEFAULT_DSN, help="PostgreSQL DSN")
    parser.add_argument("--slot", default="1", help="槽位名（如 1 / 2）")
    sub = parser.add_subparsers(dest="cmd", required=True)

    sub.add_parser("status", help="查看连接 / 序列 / 闸门状态")

    p_next = sub.add_parser("next", help="经闸门函数取号（不写入）")
    p_next.add_argument("--n", type=int, default=1)

    p_write = sub.add_parser("write", help="在本常驻连接上写入新告警")
    p_write.add_argument("--n", type=int, default=1)
    p_write.add_argument("--title", default=None)
    p_write.add_argument("--severity", default="warning",
                          choices=["critical", "warning", "info", "debug"])

    args = parser.parse_args(argv)

    conn = connect(args.dsn)
    try:
        if args.cmd == "status":
            show_status(conn, args.slot)
        elif args.cmd == "next":
            take_numbers(conn, args.slot, max(1, args.n))
        elif args.cmd == "write":
            write_alarms(conn, args.slot, max(1, args.n), args.title, args.severity)
    except Exception as exc:  # noqa: BLE001
        print(f"[slot={args.slot}] ERROR: {type(exc).__name__}: {exc}", file=sys.stderr)
        try:
            conn.rollback()
        except Exception:
            pass
        return 1
    finally:
        conn.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
