#!/usr/bin/env python3
"""关键功能端到端自测（验收脚本）。

对已启动的 Flask + PostgreSQL 栈执行，覆盖工单全部硬性要求：
  1. 健康检查 / 页面冒烟 / 序列 CACHE 配置；
  2. 两条【直连常驻】连接 + Web 进程内两条常驻槽位连接的在线写入与发号；
  3. 非法批次 400、撞号批次核对可见且提交时整批回滚（额外编号一条都不入库）；
  4. 大批量核对期间并发在线写入全部成功（核对不阻塞采集）；
  5. 两个批次并发提交同一编号：恰好一个成功，失败方整批回滚；
  6. 成功补录后历史告警按原号可查；
  7. 核心不变量：补录成功后，全程未关闭的旧连接（含 Web 槽位连接）
     接下来拿到的编号严格大于批次最大主键；第二次更高水位补录后依然成立；
  8. 闸门/序列状态、跳号可观测。

用法（本地便携 PG + 本地 Flask）：
  python scripts/selftest.py --base-url http://127.0.0.1:8000 \
      --dsn postgresql://alarm:alarmpass@127.0.0.1:55432/alarmdb
Docker Compose 内：
  docker compose --profile test run --rm selftest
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


def direct_write(conn, label: str, title: str) -> int:
    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO alarms (id, source, title, severity, payload, writer_slot) "
            "VALUES (alarm_next_id(), 'online', %s, 'warning', %s, %s) RETURNING id",
            (title, Json({"selftest": True}), label),
        )
        new_id = int(cur.fetchone()[0])
    conn.commit()
    return new_id


def direct_take(conn) -> int:
    with conn.cursor() as cur:
        cur.execute("SELECT alarm_next_id()")
        new_id = int(cur.fetchone()[0])
    conn.commit()
    return new_id


def db_one(conn, sql: str, params=None):
    with conn.cursor() as cur:
        cur.execute(sql, params)
        return cur.fetchone()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", default="http://127.0.0.1:8000")
    ap.add_argument("--dsn", default="postgresql://alarm:alarmpass@127.0.0.1:5432/alarmdb")
    args = ap.parse_args()

    cli = Client(args.base_url)
    run_tag = int(time.time() * 1000) % 10_000_000 + random.randint(0, 9999)
    # 高水位编号区间：落在 ~2.0e9，远高于早期手工/演示使用的百万级号段；
    # run_tag 随时间变化并带随机量，使脚本可在同一持久库上重复执行而不撞历史数据。
    M1 = 2_000_000_000 + (run_tag % 900_000_000)   # 首次成功批次最大主键
    M2 = M1 + 300_000                              # 第二次更高水位
    print("=" * 78)
    print(f"自测开始  base={args.base_url}  dsn={args.dsn.split('@')[-1]}  run={run_tag}")
    print(f"本次主批次最大主键 M1={M1}  二次批次 M2={M2}")
    print("=" * 78)

    # ------------------------------------------------------------------ 0. 健康/页面
    print("\n[0] 健康检查与页面冒烟")
    code, body = cli.get("/api/health", timeout=10)
    check("GET /api/health 200 且 db=ok", code == 200 and body.get("db") == "ok", f"{code} {body}")

    r = requests.get(f"{args.base_url}/", timeout=10)
    check("GET / 返回补录页", r.status_code == 200 and "旧库告警补录" in r.text, f"status={r.status_code}")
    for marker in ("两条常驻连接", "原子入库", "按原编号查询", "/api/online/slots"):
        check(f"页面包含关键元素：{marker}", marker in r.text)

    conn = psycopg2.connect(args.dsn)
    conn.autocommit = False
    cache = db_one(conn, "SELECT cache_size FROM pg_sequences WHERE sequencename='alarm_id_seq'")[0]
    check("序列 alarm_id_seq 为带缓存序列 CACHE=20", int(cache) == 20, f"cache_size={cache}")

    # ------------------------------------------------- 1. 两条直连常驻 + Web 槽位预热
    print("\n[1] 建立两条直连常驻连接 C1/C2，并预热 Web 两条槽位连接")
    c1 = psycopg2.connect(args.dsn); c1.autocommit = False
    c2 = psycopg2.connect(args.dsn); c2.autocommit = False
    pid1 = db_one(c1, "SELECT pg_backend_pid()")[0]
    pid2 = db_one(c2, "SELECT pg_backend_pid()")[0]
    check("C1/C2 是两个不同的后端会话", pid1 != pid2, f"pid1={pid1} pid2={pid2}")

    o_c1a = direct_write(c1, "selftest-C1", f"自测-C1-预热A-{run_tag}")
    o_c1b = direct_write(c1, "selftest-C1", f"自测-C1-预热B-{run_tag}")
    o_c2a = direct_write(c2, "selftest-C2", f"自测-C2-预热A-{run_tag}")
    o_c2b = direct_write(c2, "selftest-C2", f"自测-C2-预热B-{run_tag}")
    check("C1 连续两号来自同一缓存块且单调", o_c1b == o_c1a + 1, f"{o_c1a},{o_c1b}")
    check("C2 与 C1 号段不同（缓存块隔离/允许跳号）", o_c2a > o_c1b, f"C1={o_c1a}-{o_c1b} C2={o_c2a}-{o_c2b}")

    code, b = cli.post("/api/online/slots/1/write",
                       {"title": f"自测-Web槽1-预热-{run_tag}", "severity": "info"})
    o_s1 = b.get("result", {}).get("id")
    check("Web slot-1 常驻连接写入成功", code == 200 and b.get("ok") and isinstance(o_s1, int),
          f"{code} {b.get('message') or o_s1}")
    code, b = cli.post("/api/online/slots/2/write",
                       {"title": f"自测-Web槽2-预热-{run_tag}", "severity": "info"})
    o_s2 = b.get("result", {}).get("id")
    check("Web slot-2 常驻连接写入成功", code == 200 and b.get("ok") and isinstance(o_s2, int),
          f"{code} {b.get('message') or o_s2}")

    code, slots = cli.get("/api/online/slots")
    slot_states = {s["slot"]: s for s in slots.get("slots", [])}
    check("两个槽位均报告 connected",
          code == 200 and slot_states.get(1, {}).get("connected") and slot_states.get(2, {}).get("connected"),
          str(slot_states))

    # ------------------------------------------------- 2. 非法批次被拒
    print("\n[2] 非法批次校验（不落库）")
    code, b = cli.post("/api/batches", {"items": [{"id": "not-a-number", "title": "x"}]})
    check("非法 id 返回 400 + problems", code == 400 and b.get("error") == "validation_failed", f"{code}")
    code, b = cli.post("/api/batches", {"items": [{"id": 123, "title": "   "}]})
    check("空标题返回 400", code == 400, f"{code}")
    code, b = cli.post("/api/batches", {"items": []})
    check("空 items 返回 400", code == 400, f"{code}")
    code, b = cli.post("/api/batches", {"items": [{"id": -5, "title": "负号"}]})
    check("负数 id 返回 400", code == 400, f"{code}")

    # ------------------------------------------------- 3. 撞号批次整批回滚
    print("\n[3] 撞号批次：核对可见冲突，提交整批回滚，额外编号不入库")
    x_extra1 = M1 + 100_001
    x_extra2 = M1 + 100_002
    collision_batch = {
        "batch_no": f"B-SELFTEST-COLLIDE-{run_tag}",
        "items": [
            {"id": o_c1a, "title": "故意撞在线已发编号", "severity": "critical"},
            {"id": x_extra1, "title": "撞号批次附带行1"},
            {"id": x_extra2, "title": "撞号批次附带行2"},
        ],
    }
    code, b = cli.post("/api/batches", collision_batch)
    check("撞号批次可暂存（结构合法）", code == 201 and b.get("ok"), f"{code} {b}")
    xid = b["batch"]["id"]
    code, b = cli.post(f"/api/batches/{xid}/check")
    rep = b.get("report", {})
    check("核对报告标记 invalid 且列出冲突编号",
          code == 200 and rep.get("valid") is False and o_c1a in rep.get("collision_ids", []),
          str(rep.get("collision_ids")))
    code, b = cli.post(f"/api/batches/{xid}/commit")
    check("提交撞号批次返回 409 conflict", code == 409 and b.get("error") == "conflict", f"{code} {b.get('message')}")
    check("错误响应带回 collision_ids", o_c1a in b.get("collision_ids", []), str(b.get("collision_ids")))

    time.sleep(0.2)
    row_x1 = db_one(c1, "SELECT id FROM alarms WHERE id=%s", (x_extra1,))
    row_x2 = db_one(c1, "SELECT id FROM alarms WHERE id=%s", (x_extra2,))
    check("回滚后撞号批次附带行1不存在", row_x1 is None, f"row={row_x1}")
    check("回滚后撞号批次附带行2不存在", row_x2 is None, f"row={row_x2}")
    row_online = db_one(c1, "SELECT id, source FROM alarms WHERE id=%s", (o_c1a,))
    check("已提交的在线告警照常可查（未受回滚影响）",
          row_online is not None and row_online[1] == "online", str(row_online))
    code, b = cli.get(f"/api/batches/{xid}")
    check("失败批次状态落为 rolled_back", b.get("batch", {}).get("status") == "rolled_back",
          b.get("batch", {}).get("status"))

    # --------------------------------------- 4. 旗舰成功补录 B1 + 原连接不变量
    print(f"\n[4] 成功补录主批次 B1（max={M1}，含旧库原号）")
    b1_items = [
        {"id": M1 - 40, "title": f"旧库历史告警 {M1-40}", "severity": "critical",
         "alarm_time": "2026-11-18T09:00:00+08:00", "payload": {"old_ticket": "WO-OLD-001"}},
        {"id": M1 - 30, "title": f"旧库历史告警 {M1-30}", "severity": "warning"},
        {"id": M1 - 20, "title": f"旧库历史告警 {M1-20}", "severity": "info"},
        {"id": M1 - 10, "title": f"旧库历史告警 {M1-10}", "severity": "debug"},
        {"id": M1, "title": f"旧库历史告警 {M1}（批次最大主键）", "severity": "warning",
         "alarm_time": "2026-11-19T20:30:00+08:00", "payload": {"old_ticket": "WO-OLD-MAX"}},
    ]
    code, b = cli.post("/api/batches", {"batch_no": f"B-SELFTEST-B1-{run_tag}", "items": b1_items})
    check("B1 暂存 201", code == 201, f"{code} {b}")
    b1id = b["batch"]["id"]
    code, b = cli.post(f"/api/batches/{b1id}/check")
    check("B1 核对通过", code == 200 and b["report"]["valid"] is True, str(b.get("report")))
    t0 = time.time()
    code, b = cli.post(f"/api/batches/{b1id}/commit")
    dt = time.time() - t0
    check("B1 原子入库 200 committed", code == 200 and b.get("batch", {}).get("status") == "committed",
          f"{code} {b.get('message') or ''} 耗时{dt:.3f}s")
    check("B1 响应 max_id == M1", b.get("batch", {}).get("max_id") == M1, str(b.get("batch", {}).get("max_id")))

    # 原号 HTTP 查询
    for it in b1_items:
        aid = it["id"]
        code, b = cli.get(f"/api/alarms/{aid}")
        ok = code == 200 and b.get("ok") and b["item"]["source"] == "history" \
            and b["item"]["title"] == it["title"] and b["item"]["batch_id"] == b1id
        check(f"历史告警按原号可查 #{aid}", ok, f"code={code} src={b.get('item',{}).get('source')}")
    code, b = cli.get(f"/api/alarms/{M1-999999}")
    check("不存在编号返回 404", code == 404, f"{code}")

    gate = db_one(c1, "SELECT floor_id, epoch FROM alarm_seq_gate WHERE id=1")
    check("闸门 floor 单调推进且 >= B1 最大主键 M1", int(gate[0]) >= M1,
          f"floor={gate[0]} M1={M1} epoch={gate[1]}")
    seq_last = db_one(c1, "SELECT last_value FROM alarm_id_seq")[0]
    check("序列位置已推进到 >= M1（切换发号）", int(seq_last) >= M1, f"last_value={seq_last}")

    print("\n[5] 核心不变量：B1 后【原有常驻连接】继续拿号必须 > M1")
    n_c1 = direct_write(c1, "selftest-C1", f"B1后-C1-新告警-{run_tag}")
    n_c2 = direct_write(c2, "selftest-C2", f"B1后-C2-新告警-{run_tag}")
    check("原直连 C1（持有旧缓存块）新号 > M1", n_c1 > M1, f"C1 -> {n_c1}")
    check("原直连 C2（持有旧缓存块）新号 > M1", n_c2 > M1, f"C2 -> {n_c2}")

    code, b = cli.post("/api/online/slots/1/write", {"title": f"B1后-Web槽1-{run_tag}"})
    n_s1 = b.get("result", {}).get("id")
    check("原 Web 槽位连接 slot-1 新号 > M1", code == 200 and isinstance(n_s1, int) and n_s1 > M1,
          f"slot1 -> {n_s1} {b.get('message','')}")
    code, b = cli.post("/api/online/slots/2/write", {"title": f"B1后-Web槽2-{run_tag}"})
    n_s2 = b.get("result", {}).get("id")
    check("原 Web 槽位连接 slot-2 新号 > M1", code == 200 and isinstance(n_s2, int) and n_s2 > M1,
          f"slot2 -> {n_s2} {b.get('message','')}")

    c3 = psycopg2.connect(args.dsn); c3.autocommit = False
    n_c3 = direct_write(c3, "selftest-C3-fresh", f"全新连接-C3-{run_tag}")
    check("全新连接新号 > M1", n_c3 > M1, f"C3 -> {n_c3}")

    t1 = direct_take(c1); t2 = direct_take(c1)
    check("同连接连续取号均 > M1（残余旧缓存已重锚/跳号）", t1 > M1 and t2 > M1, f"take={t1},{t2}")
    code, b = cli.post("/api/online/slots/1/next")
    n_take = b.get("result", {}).get("id")
    check("Web 槽位取号（不写入）> M1", code == 200 and isinstance(n_take, int) and n_take > M1,
          f"take={n_take}")

    # ------------------------------------------------- 6. 大批量核对期间并发采集
    print("\n[6] 600 条大批次核对期间，并发在线写入全部照常入库")
    big_start = M1 + 10_000
    big_items = [{"id": big_start + i, "title": f"大批量历史 {big_start+i}"} for i in range(600)]
    code, b = cli.post("/api/batches", {"batch_no": f"B-SELFTEST-BIG-{run_tag}", "items": big_items})
    check("600 条批次暂存成功", code == 201 and b["batch"]["item_count"] == 600, f"{code}")
    big_id = b["batch"]["id"]

    traffic_errors: list[str] = []
    ids_seen: list[int] = []
    ids_lock = __import__("threading").Lock()

    def http_write_worker(slot: int, n: int):
        for i in range(n):
            code, bb = cli.post(f"/api/online/slots/{slot}/write",
                                {"title": f"并发采集-s{slot}-{i}-{run_tag}", "severity": "info"})
            if code != 200 or not bb.get("ok"):
                traffic_errors.append(f"slot{slot}#{i}: {code} {bb.get('message')}")
            else:
                with ids_lock:
                    ids_seen.append(bb["result"]["id"])

    def direct_write_worker(conn, label: str, n: int):
        for i in range(n):
            try:
                nid = direct_write(conn, label, f"并发直连-{label}-{i}-{run_tag}")
                with ids_lock:
                    ids_seen.append(nid)
            except Exception as exc:  # noqa: BLE001
                traffic_errors.append(f"{label}#{i}: {exc}")

    def check_loop():
        for _ in range(3):
            code, bb = cli.post(f"/api/batches/{big_id}/check")
            if code != 200 or not bb.get("report", {}).get("valid"):
                traffic_errors.append(f"check: {code} {bb}")
            time.sleep(0.05)

    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
        futs = [
            pool.submit(http_write_worker, 1, 6),
            pool.submit(http_write_worker, 2, 6),
            pool.submit(direct_write_worker, c1, "C1", 4),
            pool.submit(direct_write_worker, c2, "C2", 4),
            pool.submit(check_loop),
        ]
        for f in concurrent.futures.as_completed(futs):
            f.result()
    check("核对期间 20 次并发在线写入全部成功", not traffic_errors, "; ".join(traffic_errors[:5]))
    check("并发发出的编号全局唯一", len(ids_seen) == len(set(ids_seen)),
          f"n={len(ids_seen)} unique={len(set(ids_seen))}")
    check("并发期间所有新号 > M1", all(i > M1 for i in ids_seen), f"min={min(ids_seen) if ids_seen else None}")

    # 大批量原子入库
    code, b = cli.post(f"/api/batches/{big_id}/commit")
    check("600 条大批次原子入库成功", code == 200 and b["batch"]["status"] == "committed",
          f"{code} {b.get('message','')}")
    missing_big = db_one(c1, "SELECT count(*) FROM alarms WHERE id = ANY(%s)",
                         ([big_start + i for i in range(600)],))[0]
    check("600 条历史行全部在库", int(missing_big) == 600, f"count={missing_big}")

    # --------------------------------------- 7. 并发撞号提交：恰好一个成功，失败整批回滚
    print("\n[7] 两个批次并发提交共享编号：胜者入库，败者整批回滚")
    R = M1 + 100_000
    RA = R + 1001
    RB = R + 2001
    code, ba = cli.post("/api/batches", {"batch_no": f"B-SELFTEST-RACE-A-{run_tag}",
                                         "items": [{"id": R, "title": "竞态共享号 R"},
                                                   {"id": RA, "title": "竞态A独有"}]})
    code_b, bb = cli.post("/api/batches", {"batch_no": f"B-SELFTEST-RACE-B-{run_tag}",
                                           "items": [{"id": R, "title": "竞态共享号 R"},
                                                     {"id": RB, "title": "竞态B独有"}]})
    aid, bid_ = ba["batch"]["id"], bb["batch"]["id"]
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        fa = pool.submit(cli.post, f"/api/batches/{aid}/commit")
        fb = pool.submit(cli.post, f"/api/batches/{bid_}/commit")
        ca, ra = fa.result()
        cb, rb = fb.result()
    a_ok = ca == 200 and ra.get("ok")
    b_ok = cb == 200 and rb.get("ok")
    check("并发提交恰好一个成功", a_ok != b_ok, f"A: {ca} {ra.get('error')} | B: {cb} {rb.get('error')}")
    winner_id = aid if a_ok else bid_
    loser_id = bid_ if a_ok else aid
    code, lb = cli.get(f"/api/batches/{loser_id}")
    check("失败方批次状态为 rolled_back", lb["batch"]["status"] == "rolled_back", lb["batch"]["status"])
    r_exists = db_one(c1, "SELECT 1 FROM alarms WHERE id=%s", (R,)) is not None
    check("共享编号 R 最终在库（胜者写入）", r_exists)
    ra_exists = db_one(c1, "SELECT 1 FROM alarms WHERE id=%s", (RA,)) is not None
    rb_exists = db_one(c1, "SELECT 1 FROM alarms WHERE id=%s", (RB,)) is not None
    if a_ok:
        check("胜者 A 独有行 RA 在库", ra_exists)
        check("败者 B 独有行 RB 不在库（整批回滚）", not rb_exists)
    else:
        check("胜者 B 独有行 RB 在库", rb_exists)
        check("败者 A 独有行 RA 不在库（整批回滚）", not ra_exists)

    # 撞已入库历史号的批次再试一次
    x2_extra = M1 + 100_003
    code, b = cli.post("/api/batches", {"batch_no": f"B-SELFTEST-COLLIDE2-{run_tag}",
                                         "items": [{"id": M1, "title": "撞 B1 历史最大号"},
                                                   {"id": x2_extra, "title": "附带行"}]})
    x2id = b["batch"]["id"]
    code, b = cli.post(f"/api/batches/{x2id}/commit")
    check("撞已入库历史号 → 409 整批回滚", code == 409, f"{code}")
    check("附带行未入库", db_one(c1, "SELECT 1 FROM alarms WHERE id=%s", (x2_extra,)) is None)

    # --------------------------------------- 8. 第二次更高水位补录 + 原连接再验证
    print(f"\n[8] 第二次补录 B2（max={M2}，更高水位）后原连接再次验证")
    b2_items = [{"id": M2 - 7, "title": f"二次补录历史 {M2-7}"}, {"id": M2, "title": f"二次补录最大号 {M2}"}]
    code, b = cli.post("/api/batches", {"batch_no": f"B-SELFTEST-B2-{run_tag}", "items": b2_items})
    b2id = b["batch"]["id"]
    code, b = cli.post(f"/api/batches/{b2id}/commit")
    check("B2 入库成功", code == 200 and b["batch"]["status"] == "committed", f"{code} {b.get('message','')}")
    gate2 = db_one(c1, "SELECT floor_id, epoch FROM alarm_seq_gate WHERE id=1")
    check("闸门 floor 单调推进到 >= M2", int(gate2[0]) >= M2, f"floor={gate2[0]} epoch={gate2[1]}")

    n_c1b = direct_write(c1, "selftest-C1", f"B2后-C1-{run_tag}")
    n_c2b = direct_write(c2, "selftest-C2", f"B2后-C2-{run_tag}")
    check("B2 后原直连 C1 新号 > M2", n_c1b > M2, f"C1 -> {n_c1b}")
    check("B2 后原直连 C2 新号 > M2", n_c2b > M2, f"C2 -> {n_c2b}")
    code, b = cli.post("/api/online/slots/1/write", {"title": f"B2后-Web槽1-{run_tag}"})
    n_s1b = b.get("result", {}).get("id")
    check("B2 后原 Web slot-1 新号 > M2", isinstance(n_s1b, int) and n_s1b > M2, f"-> {n_s1b}")
    code, b = cli.post("/api/online/slots/2/write", {"title": f"B2后-Web槽2-{run_tag}"})
    n_s2b = b.get("result", {}).get("id")
    check("B2 后原 Web slot-2 新号 > M2", isinstance(n_s2b, int) and n_s2b > M2, f"-> {n_s2b}")

    for aid in (M2 - 7, M2):
        code, b = cli.get(f"/api/alarms/{aid}")
        check(f"B2 历史号 #{aid} 可查", code == 200 and b["item"]["source"] == "history", f"{code}")

    # ------------------------------------------------- 9. 汇总状态与跳号观测
    print("\n[9] 最终状态核对")
    code, seq = cli.get("/api/sequence")
    s = seq.get("sequence", {})
    g = seq.get("gate", {})
    c_ = seq.get("counts", {})
    check("序列状态接口返回 cache_size=20", s.get("cache_size") == 20, str(s))
    check("闸门 epoch 随成功补录增加（B1/BIG/RACE胜者/B2 至少 4 次切换）",
          g.get("epoch", 0) >= 4, f"epoch={g.get('epoch')}")
    check("告警计数一致（total = history + online）",
          c_.get("total") == c_.get("history_count") + c_.get("online_count"), str(c_))
    check("历史告警计数 >= B1(5)+BIG(600)+B2(2)+竞态胜者(2)",
          c_.get("history_count", 0) >= 609, f"history={c_.get('history_count')}")
    # 跳号/大跨度空档可观测：库中最早的在线编号（全新库首次发号为 1）
    # 与本次二次切换后的新号之间存在巨大跨度 —— 缓存块预留、setval 切换都会舍掉中间号段。
    min_online = db_one(conn, "SELECT min(id) FROM alarms WHERE source='online'")[0]
    gap = n_c1b - int(min_online)
    check("发号存在跳号/大跨度空档（最早在线号 -> 切换后新号）", gap > 1000,
          f"min_online={min_online} late={n_c1b} gap={gap}")

    code, batches = cli.get("/api/batches?limit=50")
    statuses = {x["batch_no"]: x["status"] for x in batches.get("items", [])}
    check("批次列表包含本次全部批次",
          all(f"B-SELFTEST-{tag}-{run_tag}" in statuses or
              any(k.startswith(f"B-SELFTEST-{tag}-") for k in statuses)
              for tag in ("B1", "B2", "COLLIDE", "COLLIDE2", "BIG", "RACE-A", "RACE-B")),
          f"列出 {len(statuses)} 个批次")

    c1.close(); c2.close(); c3.close(); conn.close()

    print("\n" + "=" * 78)
    print(f"自测结果：PASS={PASS}  FAIL={FAIL}")
    if FAILURES:
        print("失败项：")
        for f in FAILURES:
            print(f"  - {f}")
    print("=" * 78)
    return 1 if FAIL else 0


if __name__ == "__main__":
    raise SystemExit(main())
