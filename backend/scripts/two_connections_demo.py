#!/usr/bin/env python3
"""两条常驻连接的端到端演示（人工观摩用）。

剧情严格对应工单：
  1. 打开 A、B 两条常驻 PostgreSQL 连接，各自写入在线新告警并打印序列发号；
  2. 通过 Flask 页面同款 HTTP API 提交带原主键的历史批次并原子入库；
  3. 批次最大主键为 M；
  4. 在【全程未关闭】的 A、B 连接上继续写新告警 —— 编号必须全部 > M；
  5. 用原号 HTTP 查询补录的历史告警。

脚本可重复执行：批次编号使用时间戳派生，避免与历史运行撞号。
完整断言/故障注入见 selftest.py。
"""
from __future__ import annotations

import argparse
import os
import sys
import time

import psycopg2
from psycopg2.extras import Json
import requests

DEFAULT_BASE = os.environ.get("BASE_URL", "http://127.0.0.1:8000")
DEFAULT_DSN = os.environ.get(
    "DATABASE_URL", "postgresql://alarm:alarmpass@127.0.0.1:5432/alarmdb"
)


def write_on(conn, label: str, title: str) -> int:
    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO alarms (id, source, title, severity, payload, writer_slot) "
            "VALUES (alarm_next_id(), 'online', %s, 'warning', %s, %s) RETURNING id",
            (title, Json({"demo": True}), label),
        )
        new_id = int(cur.fetchone()[0])
    conn.commit()
    return new_id


def gate_and_seq(conn):
    with conn.cursor() as cur:
        cur.execute("SELECT last_value, cache_size FROM pg_sequences "
                    "WHERE sequencename='alarm_id_seq' AND schemaname='public'")
        seq = cur.fetchone()
        cur.execute("SELECT floor_id, epoch FROM alarm_seq_gate WHERE id=1")
        gate = cur.fetchone()
        cur.execute("SELECT pg_backend_pid()")
        pid = cur.fetchone()[0]
    return pid, seq, gate


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", default=DEFAULT_BASE)
    ap.add_argument("--dsn", default=DEFAULT_DSN)
    args = ap.parse_args()

    print("=" * 72)
    print("双常驻连接 × 历史补录切换 演示")
    print("=" * 72)

    conn_a = psycopg2.connect(args.dsn)
    conn_b = psycopg2.connect(args.dsn)
    conn_a.autocommit = conn_b.autocommit = False

    pid_a, seq0, gate0 = gate_and_seq(conn_a)
    pid_b, _, _ = gate_and_seq(conn_b)
    print(f"[连接A] 常驻 backend_pid={pid_a}")
    print(f"[连接B] 常驻 backend_pid={pid_b}")
    print(f"[切换前] 序列 last_value={seq0[0]} cache={seq0[1]} "
          f"闸门 floor={gate0[0]} epoch={gate0[1]}")

    print("\n-- 阶段1：两条常驻连接各自写入在线告警（序列带缓存发号）--")
    a1 = write_on(conn_a, "demo-A", f"演示-A-在线告警-{int(time.time())}")
    b1 = write_on(conn_b, "demo-B", f"演示-B-在线告警-{int(time.time())}")
    a2 = write_on(conn_a, "demo-A", f"演示-A-第二条-{int(time.time())}")
    b2 = write_on(conn_b, "demo-B", f"演示-B-第二条-{int(time.time())}")
    print(f"[A] 发出编号: {a1}, {a2}")
    print(f"[B] 发出编号: {b1}, {b2}")

    print("\n-- 阶段2：提交带原主键的历史批次并核对、入库 --")
    run_tag = int(time.time()) % 900_000
    m = 8_000_000 + run_tag          # 批次最大原主键（每次运行不同）
    items = [
        {"id": m - 30, "title": f"旧库历史告警 {m-30}（工单 WO-OLD）", "severity": "critical",
         "alarm_time": "2026-11-19T10:00:00+08:00", "payload": {"legacy": True}},
        {"id": m - 20, "title": f"旧库历史告警 {m-20}", "severity": "warning"},
        {"id": m - 10, "title": f"旧库历史告警 {m-10}", "severity": "info"},
        {"id": m,      "title": f"旧库历史告警 {m}（批次最大主键）", "severity": "warning"},
    ]
    r = requests.post(f"{args.base_url}/api/batches",
                      json={"batch_no": f"B-DEMO-{run_tag}", "items": items}, timeout=30)
    r.raise_for_status()
    batch = r.json()["batch"]
    bid = batch["id"]
    print(f"批次已暂存: {batch['batch_no']} id={bid} 条数={batch['item_count']} max={batch['max_id']}")

    r = requests.post(f"{args.base_url}/api/batches/{bid}/check", timeout=30)
    rep = r.json()["report"]
    print(f"核对报告: valid={rep['valid']} 冲突={rep['collision_ids']}")

    r = requests.post(f"{args.base_url}/api/batches/{bid}/commit", timeout=60)
    body = r.json()
    if r.status_code != 200 or not body.get("ok"):
        print(f"入库失败: {r.status_code} {body}", file=sys.stderr)
        return 1
    print(f"入库成功: status={body['batch']['status']} 序列推进位置="
          f"{body['batch']['check_report'].get('sequence_position')}")

    print("\n-- 阶段3：原连接 A/B 不重连，继续写入新告警（关键不变量）--")
    na = write_on(conn_a, "demo-A", f"切换后-A-新告警-{int(time.time())}")
    nb = write_on(conn_b, "demo-B", f"切换后-B-新告警-{int(time.time())}")
    print(f"[A] 切换后新编号 -> {na} （必须 > 批次最大 {m}）")
    print(f"[B] 切换后新编号 -> {nb} （必须 > 批次最大 {m}）")
    ok = na > m and nb > m
    print(f"不变量断言: {'PASS ✅' if ok else 'FAIL ❌'}")

    print("\n-- 阶段4：按原号查询补录历史告警 --")
    r = requests.get(f"{args.base_url}/api/alarms/{m}", timeout=15)
    found = r.json()
    if found.get("ok"):
        a = found["item"]
        print(f"GET /api/alarms/{m} -> #{a['id']} source={a['source']} title={a['title']!r} "
              f"batch={a['batch_id']}")
    else:
        print(f"查询原号 {m} 失败: {found}", file=sys.stderr)
        ok = False

    pid_a2, seq1, gate1 = gate_and_seq(conn_a)
    print(f"\n[切换后] 序列 last_value={seq1[0]} cache={seq1[1]} "
          f"闸门 floor={gate1[0]} epoch={gate1[1]}")
    print("=" * 72)
    print("演示结果:", "全部通过 ✅" if ok else "存在失败 ❌")
    conn_a.close(); conn_b.close()
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
