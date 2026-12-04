#!/usr/bin/env python3
"""序列事故修复 CLI：对被“失败/中断的近 BIGINT 补录”污染的 alarm_id_seq 做保守回锚。

背景：旧版本把 ``setval(alarm_id_seq, 批次最大原号)`` 放在补录提交事务内，
而 PostgreSQL 的序列推进是非事务性的——事务回滚/进程中断后 setval 仍然生效，
近 BIGINT 上限的原号会把在线序列推到 MAXVALUE 附近，导致在线发号
``2200H sequence_generator_limit_exceeded``。

修复后的应用在 ``alarm_next_id()`` 内已带自动事故回锚（绝大多数情况下
在线写入第一次调用即自愈，无需本脚本）。本脚本供运维在【旧版本遗留库】上
显式执行一次修复并打印前后观测：

    python scripts/repair_sequence.py --dsn postgresql://alarm:alarmpass@127.0.0.1:5432/alarmdb

锚点 = GREATEST(alarm_seq_gate.floor_id, alarms 最大 id)，
保证不低于任何已成功补录高水位、不复用任何已入库主键；被舍弃的巨号段即跳号。
"""
from __future__ import annotations

import argparse
import os
import sys

import psycopg2

DEFAULT_DSN = os.environ.get(
    "DATABASE_URL", "postgresql://alarm:alarmpass@127.0.0.1:5432/alarmdb"
)


def main() -> int:
    ap = argparse.ArgumentParser(description="修复被失败近上限补录污染的在线序列")
    ap.add_argument("--dsn", default=DEFAULT_DSN)
    args = ap.parse_args()

    conn = psycopg2.connect(args.dsn)
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT seq_before, gate_floor, db_max_id, anchor, seq_after, repaired "
                "FROM alarm_repair_sequence()"
            )
            row = cur.fetchone()
        if row is None:
            print("修复函数无返回（schema 未升级？请先启动一次新版 Web 以执行 schema.sql）",
                  file=sys.stderr)
            return 2
        seq_before, gate_floor, db_max_id, anchor, seq_after, repaired = row
        print("=" * 72)
        print("alarm_id_seq 事故修复结果")
        print("=" * 72)
        print(f"  修复前序列 last_value : {seq_before}")
        print(f"  闸门 floor_id         : {gate_floor}  （历次成功补录最大原号）")
        print(f"  alarms 最大 id        : {db_max_id}")
        print(f"  安全回锚点 anchor     : {anchor}")
        print(f"  修复后序列 last_value : {seq_after}")
        print(f"  是否执行了回锚        : {'是（检测到巨型残留）' if repaired else '否（序列正常，无需修复）'}")
        print("=" * 72)
        if repaired:
            print("✅ 序列已回到安全号段；两条常驻连接下一次发号时，"
                  "alarm_next_id() 会同会话刷新缓存，无需重连即可继续写入。")
        else:
            print("ℹ️  序列位置与安全锚点一致，未做改动。")
        return 0
    except Exception as exc:  # noqa: BLE001
        print(f"修复失败: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    finally:
        conn.close()


if __name__ == "__main__":
    raise SystemExit(main())
