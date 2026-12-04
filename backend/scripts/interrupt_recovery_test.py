#!/usr/bin/env python3
"""中断补录恢复 × 正常切换 回归演练（修复“近 BIGINT 原号批次中断耗尽在线序列”）。

对已启动的 Flask + PostgreSQL 栈执行，三个场景逐条核对工单硬性要求：

  A. 真实 HTTP API 失败的近上限批次（撞号 → 409、整批回滚）：
     修复后的提交事务不再调用 setval，因此提交前后 alarm_id_seq 的
     last_value 与闸门 floor/epoch 完全不变；失败批次的近上限原号
     一条都不入库；两条 Web 常驻槽位（backend pid 不变 = 无需重连）、
     两条脚本直连常驻连接与一条全新连接随后都能写出【正常号段】。

  B. 复刻“补录在最终提交前中断”留在数据库里的残留状态：
     用直连会话执行旧版危险动作 ``BEGIN; setval(seq, 近MAX); ROLLBACK;``
     （PostgreSQL 序列推进非事务性，setval 残留——这正是事故根源）。
     修复后的 alarm_next_id() 事故防护在第一次取号时自动识别并回锚自愈：
     Web 两条常驻槽位（pid 不变）、直连常驻连接、全新连接全部写入成功，
     发出的号回到正常区间，且没有任何近上限巨号入库；
     显式修复函数 alarm_repair_sequence() 同样可用。

  C. 一次正常切换：中高水位批次经 暂存→核对（期间并发在线写入照常）→
     原子入库；历史行按原号可查；闸门单调推进；【全程未关闭的同一批
     连接】（Web slot-1/2、直连 D1/D2）与全新连接接下来的编号严格
     高于提交后闸门 floor（= 历次成功补录最大原号）。

用法（Docker Compose）：
  docker compose --profile recovery run --rm recovery
本地便携栈：
  python scripts/interrupt_recovery_test.py \
      --base-url http://127.0.0.1:8000 \
      --dsn postgresql://alarm:alarmpass@127.0.0.1:55432/alarm_fix
退出码 0 = 全部断言通过。
"""
from __future__ import annotations

import argparse
import concurrent.futures
import random
import sys
import time
from typing import Any

import psycopg2
from psycopg2.extras import Json
import requests

PASS = 0
FAIL = 0
FAILURES: list[str] = []

BIGINT_MAX = 9223372036854775807
# 事故批次原号：距 BIGINT 上限仅 7（“接近 BIGINT 上限”）。
NEAR_MAX = BIGINT_MAX - 7
# 自愈后发出的正常号必须远低于该线（比近上限低 100 亿），
# 足以区分“正常号段（含历次成功补录的 ~1e7 级水位）”与“中毒巨号 ~9.22e18”。
NORMAL_CEILING = NEAR_MAX - 10_000_000_000


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  ✅ PASS  {name}" + (f"  [{detail}]" if detail else ""))
    else:
        FAIL += 1
        FAILURES.append(f"{name} :: {detail}")
        print(f"  ❌ FAIL  {name}  [{detail}]")


class Client:
    def __init__(self, base_url: str):
        self.base = base_url.rstrip("/")
        self.s = requests.Session()

    def call(self, method: str, path: str, **kw) -> tuple[int, dict[str, Any]]:
        url = f"{self.base}{path}"
        try:
            resp = self.s.request(method, url, timeout=kw.pop("timeout", 60), **kw)
            try:
                return resp.status_code, resp.json()
            except Exception:
                return resp.status_code, {"_raw": resp.text[:500]}
        except requests.RequestException as exc:
            return 0, {"_transport_error": str(exc)}

    def get(self, path, **kw):
        return self.call("GET", path, **kw)

    def post(self, path, body=None, **kw):
        return self.call("POST", path, json=body or {}, **kw)


def scalar(conn, sql: str, params=None):
    with conn.cursor() as cur:
        cur.execute(sql, params)
        return cur.fetchone()[0]


def direct_write(conn, label: str, title: str) -> int:
    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO alarms (id, source, title, severity, payload, writer_slot) "
            "VALUES (alarm_next_id(), 'online', %s, 'warning', %s, %s) RETURNING id",
            (title, Json({"recovery_test": True, "label": label}), label),
        )
        new_id = int(cur.fetchone()[0])
    conn.commit()
    return new_id


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", default="http://127.0.0.1:8000")
    ap.add_argument("--dsn", default="postgresql://alarm:alarmpass@127.0.0.1:5432/alarmdb")
    args = ap.parse_args()

    cli = Client(args.base_url)
    tag = int(time.time()) * 1000 % 10_000_000 + random.randint(0, 9999)
    m_ok = 5_000_000 + (tag % 1_500_000)  # 本次正常切换水位（5.0M ~ 6.5M，随运行变化）

    print("=" * 80)
    print("中断补录恢复 × 正常切换 回归演练")
    print(f"base={args.base_url}  dsn={args.dsn.split('@')[-1]}  tag={tag}")
    print(f"近上限事故原号 NEAR_MAX={NEAR_MAX}  本次正常切换 M_OK={m_ok}")
    print("=" * 80)

    # ------------------------------------------------------------- 0. 健康/页面
    print("\n[0] 健康检查与原网页冒烟")
    code, h = cli.get("/api/health", timeout=10)
    check("GET /api/health 200 且 db=ok", code == 200 and h.get("db") == "ok", f"{code} {h}")
    r = requests.get(f"{args.base_url}/", timeout=10)
    check("GET / 返回原补录页（含标题与关键入口）",
          r.status_code == 200 and "旧库告警补录" in r.text
          and "/api/online/slots" in r.text and "原子入库" in r.text,
          f"status={r.status_code}")

    # 断言用只读连接（autocommit，避免长事务快照）
    db = psycopg2.connect(args.dsn)
    db.autocommit = True

    # 两条脚本侧直连【常驻】连接 D1/D2（全程不关闭、不重连）
    d1 = psycopg2.connect(args.dsn); d1.autocommit = False
    d2 = psycopg2.connect(args.dsn); d2.autocommit = False
    pid_d1 = scalar(d1, "SELECT pg_backend_pid()")
    pid_d2 = scalar(d2, "SELECT pg_backend_pid()")
    check("D1/D2 是两条不同的常驻直连会话", pid_d1 != pid_d2, f"pid={pid_d1},{pid_d2}")

    # ------------------------------------------------- 1. 预热四条常驻发号路径
    print("\n[1] 预热 Web slot-1/slot-2 与直连 D1/D2，记录 backend pid 与低号缓存")
    code, b = cli.post("/api/online/slots/1/write",
                       {"title": f"恢复演练-Web槽1预热-{tag}", "severity": "info"})
    ws1 = b.get("result", {}).get("id")
    pid_s1 = b.get("result", {}).get("backend_pid")
    check("Web slot-1 预热写入成功", code == 200 and isinstance(ws1, int), f"{code} {b.get('message')}")
    code, b = cli.post("/api/online/slots/2/write",
                       {"title": f"恢复演练-Web槽2预热-{tag}", "severity": "info"})
    ws2 = b.get("result", {}).get("id")
    pid_s2 = b.get("result", {}).get("backend_pid")
    check("Web slot-2 预热写入成功", code == 200 and isinstance(ws2, int), f"{code} {b.get('message')}")

    wd1 = direct_write(d1, "recovery-D1", f"恢复演练-D1预热-{tag}")
    wd2 = direct_write(d2, "recovery-D2", f"恢复演练-D2预热-{tag}")
    print(f"    预热编号: web slot1=#{ws1}(pid {pid_s1})  slot2=#{ws2}(pid {pid_s2}) "
          f"D1=#{wd1}(pid {pid_d1})  D2=#{wd2}(pid {pid_d2})")
    check("预热编号均为正常号段（远低于近上限）",
          all(isinstance(x, int) and x < NORMAL_CEILING for x in (ws1, ws2, wd1, wd2)),
          f"{ws1},{ws2},{wd1},{wd2}")

    seq0 = scalar(db, "SELECT last_value FROM alarm_id_seq")
    gate0 = scalar(db, "SELECT floor_id FROM alarm_seq_gate WHERE id=1")
    epoch0 = scalar(db, "SELECT epoch FROM alarm_seq_gate WHERE id=1")
    print(f"    演练起点: sequence last_value={seq0}  gate floor={gate0} epoch={epoch0}")

    # ----------------------------- 2. 场景 A：真实 API 近上限批次失败不耗号段
    print(f"\n[2] 场景 A：近上限批次（max={NEAR_MAX}）撞号提交 → 409 整批回滚，序列不动")
    batch_a = {
        "batch_no": f"B-RECOVERY-A-{tag}",
        "items": [
            {"id": ws1, "title": "A-故意撞 Web slot-1 已发在线号", "severity": "critical"},
            {"id": NEAR_MAX - 20, "title": "A-近上限附带行1", "severity": "critical"},
            {"id": NEAR_MAX, "title": "A-近上限批次最大原号", "severity": "critical"},
        ],
    }
    code, b = cli.post("/api/batches", batch_a)
    check("A 批次暂存 201（结构合法，近 BIGINT 编号被接受）", code == 201 and b.get("ok"),
          f"{code} {b.get('error') or ''}")
    aid = b["batch"]["id"]
    code, chk = cli.post(f"/api/batches/{aid}/check")
    rep = chk.get("report", {})
    check("A 核对报告 invalid 且冲突包含已存在的在线号",
          code == 200 and rep.get("valid") is False and ws1 in rep.get("collision_ids", []),
          str(rep.get("collision_ids")))

    seq_before_commit = scalar(db, "SELECT last_value FROM alarm_id_seq")
    floor_before = scalar(db, "SELECT floor_id FROM alarm_seq_gate WHERE id=1")
    epoch_before = scalar(db, "SELECT epoch FROM alarm_seq_gate WHERE id=1")
    code, b = cli.post(f"/api/batches/{aid}/commit")
    check("A 提交返回 409 conflict（整批回滚）",
          code == 409 and b.get("error") == "conflict", f"{code} {b.get('message')}")

    seq_after_commit = scalar(db, "SELECT last_value FROM alarm_id_seq")
    floor_after = scalar(db, "SELECT floor_id FROM alarm_seq_gate WHERE id=1")
    epoch_after = scalar(db, "SELECT epoch FROM alarm_seq_gate WHERE id=1")
    check("关键：失败提交前后序列 last_value 完全不变（失败批次原号不耗在线号段）",
          seq_after_commit == seq_before_commit,
          f"before={seq_before_commit} after={seq_after_commit}")
    check("关键：失败提交不推进闸门 floor/epoch",
          floor_after == floor_before and epoch_after == epoch_before,
          f"floor {floor_before}->{floor_after} epoch {epoch_before}->{epoch_after}")

    code, bd = cli.get(f"/api/batches/{aid}")
    check("A 批次终态 rolled_back（页面可见失败原因）",
          bd.get("batch", {}).get("status") == "rolled_back", bd.get("batch", {}).get("status"))
    n_huge_a = scalar(db, "SELECT count(*) FROM alarms WHERE id = ANY(%s)",
                      ([NEAR_MAX - 20, NEAR_MAX],))
    check("A 近上限两行均未入库（整批回滚）", int(n_huge_a) == 0, f"count={n_huge_a}")
    code, one = cli.get(f"/api/alarms/{ws1}")
    check("撞掉的已入库在线告警照常可查", code == 200 and one.get("item", {}).get("source") == "online",
          f"code={code}")

    # A 之后：原 Web 槽位（pid 不变）+ D1/D2 + 全新 D3 立即写
    code, b = cli.post("/api/online/slots/1/write", {"title": f"A后-slot1-继续采集-{tag}"})
    a_s1 = b.get("result", {}).get("id"); pid_s1_a = b.get("result", {}).get("backend_pid")
    check("A 后原 Web slot-1 无需重连即写入成功且 pid 不变",
          code == 200 and pid_s1_a == pid_s1 and isinstance(a_s1, int) and a_s1 < NORMAL_CEILING,
          f"code={code} id={a_s1} pid={pid_s1_a} (warm pid {pid_s1}) {b.get('message','')}")
    code, b = cli.post("/api/online/slots/2/write", {"title": f"A后-slot2-继续采集-{tag}"})
    a_s2 = b.get("result", {}).get("id"); pid_s2_a = b.get("result", {}).get("backend_pid")
    check("A 后原 Web slot-2 无需重连即写入成功且 pid 不变",
          code == 200 and pid_s2_a == pid_s2 and isinstance(a_s2, int) and a_s2 < NORMAL_CEILING,
          f"code={code} id={a_s2} pid={pid_s2_a} (warm pid {pid_s2}) {b.get('message','')}")
    a_d1 = direct_write(d1, "recovery-D1", f"A后-D1-{tag}")
    a_d2 = direct_write(d2, "recovery-D2", f"A后-D2-{tag}")
    d3 = psycopg2.connect(args.dsn); d3.autocommit = False
    a_d3 = direct_write(d3, "recovery-D3-fresh", f"A后-全新连接D3-{tag}")
    check("A 后直连常驻 D1/D2 与全新 D3 均写出正常号段",
          all(x < NORMAL_CEILING for x in (a_d1, a_d2, a_d3)),
          f"D1={a_d1} D2={a_d2} D3={a_d3}")
    d3.close()

    # ----------------- 3. 场景 B：中断残留（旧 setval 泄漏）后的自动自愈
    print(f"\n[3] 场景 B：注入“提交中断”残留 setval({NEAR_MAX})（ROLLBACK 不撤销序列推进）")
    poison = psycopg2.connect(args.dsn); poison.autocommit = False
    pc = poison.cursor()
    pc.execute("SELECT setval('alarm_id_seq', %s, true)", (NEAR_MAX,))
    poisoned_pos = int(pc.fetchone()[0])
    poison.rollback()  # 模拟进程中断/事务中止；setval 的序列效果按 PG 语义保留
    poison.close()
    residue = scalar(db, "SELECT last_value FROM alarm_id_seq")
    check("残留确认：ROLLBACK 后序列仍停在近上限位置（事故根因）",
          residue == NEAR_MAX and poisoned_pos == NEAR_MAX, f"last_value={residue}")
    gate_now = scalar(db, "SELECT floor_id FROM alarm_seq_gate WHERE id=1")
    check("残留状态下闸门仍为成功补录高水位（未被失败批次推进）", gate_now == floor_after,
          f"gate={gate_now} expected={floor_after}")

    print("    -- 不做任何重连/重启，直接经原页面同款 API 与原连接发号 --")
    code, b = cli.post("/api/online/slots/1/write", {"title": f"B-自愈-slot1-{tag}", "severity": "critical"})
    b_s1 = b.get("result", {}).get("id"); pid_s1_b = b.get("result", {}).get("backend_pid")
    check("中毒后原 Web slot-1 首次写入即自愈：200 且编号回到正常区间、pid 不变",
          code == 200 and isinstance(b_s1, int) and b_s1 < NORMAL_CEILING and pid_s1_b == pid_s1,
          f"code={code} id={b_s1} pid={pid_s1_b} {b.get('message','')}")
    code, b = cli.post("/api/online/slots/2/next")
    b_s2n = b.get("result", {}).get("id"); pid_s2_b = b.get("result", {}).get("backend_pid")
    check("中毒后原 Web slot-2 取号自愈：200、正常号段、pid 不变",
          code == 200 and isinstance(b_s2n, int) and b_s2n < NORMAL_CEILING and pid_s2_b == pid_s2,
          f"code={code} id={b_s2n} pid={pid_s2_b} {b.get('message','')}")
    b_d1 = direct_write(d1, "recovery-D1", f"B-自愈-D1-{tag}")
    b_d2 = direct_write(d2, "recovery-D2", f"B-自愈-D2-{tag}")
    d4 = psycopg2.connect(args.dsn); d4.autocommit = False
    b_d4 = direct_write(d4, "recovery-D4-fresh", f"B-自愈-全新D4-{tag}")
    check("中毒后直连常驻 D1/D2 与全新连接 D4 全部写入成功且号段正常",
          all(isinstance(x, int) and x < NORMAL_CEILING for x in (b_d1, b_d2, b_d4)),
          f"D1={b_d1} D2={b_d2} D4={b_d4}")
    d4.close()

    n_giant = scalar(db, "SELECT count(*) FROM alarms WHERE id >= %s", (NEAR_MAX - 1000,))
    check("自愈过程中没有任何近上限巨号写入 alarms", int(n_giant) == 0, f"giant_rows={n_giant}")
    seq_healed = scalar(db, "SELECT last_value FROM alarm_id_seq")
    check("序列元组已回锚到正常位置（不再贴近 BIGINT 上限）", seq_healed < NORMAL_CEILING,
          f"last_value={seq_healed}")
    code, slots = cli.get("/api/online/slots")
    pids_now = {s["slot"]: s["backend_pid"] for s in slots.get("slots", [])}
    check("页面槽位状态显示两条常驻连接全程未重连（pid 与预热一致）",
          pids_now.get(1) == pid_s1 and pids_now.get(2) == pid_s2 and
          all(s["connected"] for s in slots.get("slots", [])), str(pids_now))

    # 显式修复函数：再次投毒后调用 alarm_repair_sequence()
    poison2 = psycopg2.connect(args.dsn); poison2.autocommit = False
    with poison2.cursor() as pc2:
        pc2.execute("SELECT setval('alarm_id_seq', %s, true)", (NEAR_MAX,))
    poison2.rollback(); poison2.close()
    repair_detail = None
    with db.cursor() as cur:
        cur.execute("SELECT seq_before, gate_floor, db_max_id, anchor, seq_after, repaired "
                    "FROM alarm_repair_sequence()")
        repair_detail = cur.fetchone()
    check("alarm_repair_sequence() 检测到污染并执行回锚（repaired=true）",
          repair_detail is not None and repair_detail[5] is True
          and repair_detail[0] == NEAR_MAX and repair_detail[4] == repair_detail[3]
          and repair_detail[4] < NORMAL_CEILING,
          str(repair_detail))
    code, b = cli.post("/api/online/slots/1/write", {"title": f"B-修复函数后-slot1-{tag}"})
    check("显式修复后 Web slot-1 写入继续成功", code == 200 and b.get("result", {}).get("id", 0) < NORMAL_CEILING,
          f"{code} {b.get('message','')}")

    # ----------------------------- 4. 场景 C：一次正常切换 + 原连接不变量
    print(f"\n[4] 场景 C：正常补录切换 M_OK={m_ok}；核对期间并发在线写入；原连接新号 > 闸门 floor")
    c_items = [
        {"id": m_ok - 30, "title": f"C-旧库历史 {m_ok-30}", "severity": "critical",
         "alarm_time": "2026-11-25T10:00:00+08:00", "payload": {"old_ticket": "WO-RECOV-C"}},
        {"id": m_ok - 20, "title": f"C-旧库历史 {m_ok-20}", "severity": "warning"},
        {"id": m_ok - 10, "title": f"C-旧库历史 {m_ok-10}", "severity": "info"},
        {"id": m_ok, "title": f"C-旧库历史最大原号 {m_ok}", "severity": "warning"},
    ]
    code, b = cli.post("/api/batches", {"batch_no": f"B-RECOVERY-C-{tag}", "items": c_items})
    check("C 批次暂存 201", code == 201, f"{code} {b.get('error') or ''}")
    cid = b["batch"]["id"]

    traffic_errors: list[str] = []

    def concurrent_check():
        for _ in range(3):
            c, bb = cli.post(f"/api/batches/{cid}/check")
            if c != 200 or not bb.get("report", {}).get("valid"):
                traffic_errors.append(f"check {c}: {bb}")
            time.sleep(0.03)

    def concurrent_slot_write(slot: int, i: int):
        c, bb = cli.post(f"/api/online/slots/{slot}/write",
                         {"title": f"C-核对并发-slot{slot}-{i}-{tag}"})
        if c != 200 or not bb.get("ok"):
            traffic_errors.append(f"slot{slot}#{i}: {c} {bb.get('message')}")

    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        futs = [pool.submit(concurrent_check)]
        futs += [pool.submit(concurrent_slot_write, 1, i) for i in range(3)]
        futs += [pool.submit(concurrent_slot_write, 2, i) for i in range(3)]
        for f in concurrent.futures.as_completed(futs):
            f.result()
    check("C 核对期间 6 次并发 Web 槽位写入全部成功（核对不阻塞采集）",
          not traffic_errors, "; ".join(traffic_errors[:3]))

    epoch_c_before = scalar(db, "SELECT epoch FROM alarm_seq_gate WHERE id=1")
    code, b = cli.post(f"/api/batches/{cid}/commit")
    cb = b.get("batch", {})
    check("C 正常批次原子入库 200 committed",
          code == 200 and cb.get("status") == "committed" and cb.get("max_id") == m_ok,
          f"{code} {b.get('message') or cb.get('status')}")
    rep_pos = cb.get("check_report", {}).get("sequence_position")
    check("C 提交后序列已最佳努力前锚（report.sequence_position >= M_OK）",
          isinstance(rep_pos, int) and rep_pos >= m_ok, f"sequence_position={rep_pos}")

    floor_c = scalar(db, "SELECT floor_id FROM alarm_seq_gate WHERE id=1")
    epoch_c_after = scalar(db, "SELECT epoch FROM alarm_seq_gate WHERE id=1")
    check("C 后闸门 floor 单调推进且 >= 本批 M_OK（= 历次成功补录最大原号）",
          floor_c >= m_ok and epoch_c_after == epoch_c_before + 1,
          f"floor={floor_c} M_OK={m_ok} epoch {epoch_c_before}->{epoch_c_after}")

    for it in c_items:
        aid = it["id"]
        code, one = cli.get(f"/api/alarms/{aid}")
        ok = code == 200 and one.get("item", {}).get("source") == "history" \
            and one["item"].get("batch_id") == cid and one["item"]["title"] == it["title"]
        check(f"C 历史告警按原号 #{aid} 可查且归属批次", ok, f"code={code}")

    # 核心不变量：同一批未关闭连接在切换后取号必须 > floor_c
    post_ids: list[int] = []
    c_d1 = direct_write(d1, "recovery-D1", f"C切换后-D1-{tag}"); post_ids.append(c_d1)
    c_d2 = direct_write(d2, "recovery-D2", f"C切换后-D2-{tag}"); post_ids.append(c_d2)
    code, b = cli.post("/api/online/slots/1/write", {"title": f"C切换后-slot1-{tag}"})
    c_s1 = b.get("result", {}).get("id"); c_pid1 = b.get("result", {}).get("backend_pid"); post_ids.append(c_s1)
    check("C 后原 Web slot-1（pid 始终未变）新号 > 闸门 floor",
          code == 200 and isinstance(c_s1, int) and c_s1 > floor_c and c_pid1 == pid_s1,
          f"slot1 -> {c_s1} floor={floor_c} pid={c_pid1}/{pid_s1} {b.get('message','')}")
    code, b = cli.post("/api/online/slots/2/write", {"title": f"C切换后-slot2-{tag}"})
    c_s2 = b.get("result", {}).get("id"); c_pid2 = b.get("result", {}).get("backend_pid"); post_ids.append(c_s2)
    check("C 后原 Web slot-2（pid 始终未变）新号 > 闸门 floor",
          code == 200 and isinstance(c_s2, int) and c_s2 > floor_c and c_pid2 == pid_s2,
          f"slot2 -> {c_s2} floor={floor_c} pid={c_pid2}/{pid_s2} {b.get('message','')}")
    check("C 后原直连常驻 D1/D2 新号 > 闸门 floor（不重连）",
          c_d1 > floor_c and c_d2 > floor_c, f"D1={c_d1} D2={c_d2} floor={floor_c}")
    d5 = psycopg2.connect(args.dsn); d5.autocommit = False
    c_d5 = direct_write(d5, "recovery-D5-fresh", f"C切换后-全新D5-{tag}"); post_ids.append(c_d5)
    check("C 后全新连接 D5 新号 > 闸门 floor", c_d5 > floor_c, f"D5={c_d5} floor={floor_c}")
    d5.close()
    code, b = cli.post("/api/online/slots/1/next")
    c_t1 = b.get("result", {}).get("id"); post_ids.append(c_t1)
    code2, b2 = cli.post("/api/online/slots/1/next")
    c_t2 = b2.get("result", {}).get("id"); post_ids += [c_t2]
    check("C 后原 slot-1 连续取号均 > floor（旧缓存已重锚/允许跳号）",
          isinstance(c_t1, int) and c_t1 > floor_c and isinstance(c_t2, int) and c_t2 > floor_c,
          f"take={c_t1},{c_t2} floor={floor_c}")
    check("C 后各路径发出编号全局唯一", len(post_ids) == len(set(post_ids)),
          f"ids={post_ids}")

    # 最终页面/接口状态
    code, seq = cli.get("/api/sequence")
    c_ = seq.get("counts", {})
    check("/api/sequence 正常返回且计数一致",
          code == 200 and c_.get("total") == c_.get("history_count") + c_.get("online_count"),
          str(seq.get("counts")))
    code, batches = cli.get("/api/batches?limit=50")
    nos = {x["batch_no"]: x["status"] for x in batches.get("items", [])}
    batch_c_no = f"B-RECOVERY-C-{tag}"
    check("页面批次列表包含 A(rolled_back) 与 C(committed)",
          nos.get(batch_a["batch_no"]) == "rolled_back" and nos.get(batch_c_no) == "committed",
          str({k: v for k, v in nos.items() if "RECOVERY" in k}))

    d1.close(); d2.close(); db.close()

    print("\n" + "=" * 80)
    print(f"中断恢复演练结果：PASS={PASS}  FAIL={FAIL}")
    if FAILURES:
        print("失败项：")
        for f in FAILURES:
            print(f"  - {f}")
    print("=" * 80)
    return 1 if FAIL else 0


if __name__ == "__main__":
    raise SystemExit(main())
