# 旧库告警补录 × 在线采集发号（Flask + PostgreSQL + Docker Compose）

工单场景：工单系统仍在引用**旧库的告警编号**。需要一个补录页，把带原主键的历史告警批次
原子地写回新库；与此同时在线采集不能停，新告警继续用**带缓存的序列**发号。
补录成功后，历史告警按原号可查，并且**包括两条长期保持的数据库连接在内**，
它们接下来拿到的新号都必须高于批次最大主键。撞号或任何写入失败时，整批历史告警不入库，
已提交的在线告警照常可查。

---

## 1. 需求与实现对照

| 工单要求 | 实现 |
| --- | --- |
| Flask + PostgreSQL 补录页 | `backend/app`（Flask 3）+ `postgres:16-alpine`；页面 `GET /`（`templates/index.html`，原生 JS，无外部 CDN 依赖） |
| 网页可提交带原主键的告警批次 | `POST /api/batches`（暂存）→ `POST /api/batches/<id>/check`（核对）→ `POST /api/batches/<id>/commit`（原子入库）；页面提供「暂存 / 提交并核对 / 提交并原子入库」 |
| 在线写入用带缓存的序列 | `CREATE SEQUENCE alarm_id_seq AS BIGINT CACHE 20`；在线 INSERT 的 `id` 由 `alarm_next_id()` 内部 `nextval('alarm_id_seq')` 发出 |
| 两条常驻连接分别写入并查看序列编号 | ① 网页右侧「在线采集」控制台：Flask 进程内持有且仅持有 `slot-1`/`slot-2` 两条 psycopg2 长连接（各自带线程锁），可写入/取号/重连并显示 backend pid 与最近编号；② 命令行 `scripts/persistent_writer.py --slot 1/2`；③ `scripts/two_connections_demo.py` 双连接剧情演示；④ `scripts/selftest.py` 另开两条直连常驻连接做断言 |
| 核对批次时新告警照常入库 | 核对只做 `SELECT ... WHERE id = ANY(...)` 与报告落库，不取写锁、不阻塞在线写入；自测在 600 条批次核对的同时发起 20 次并发在线写入，全部成功 |
| 切换发号可短暂等待、允许跳号 | 补录提交与在线取号共用一把事务级咨询锁 `pg_advisory_xact_lock(881726354810293847)`，竞争方在锁上短暂等待；`setval` 推进与缓存块预留产生的空档即跳号（自测显式观测到 ~1 到 ~20 亿的跨度） |
| **近 BIGINT 上限批次中断/失败后，在线发号不再耗尽（本次修复）** | **根因**：旧版把 `setval(seq, 批次最大原号)` 放在补录事务内，而序列推进**非事务性**——事务在 setval 后中断/回滚，巨号位置仍残留，闸门却随事务回滚为 0，在线号随即撞 MAXVALUE。**修复**：① 提交事务只写整批行 + 闸门（均可原子回滚），事务内**不再触碰序列**；② 批次 COMMIT 成功后才在独立短事务里最佳努力前锚序列；③ `alarm_next_id()` 增加中毒残留守卫（序列元组超出 `GREATEST(floor,max(alarms.id))` 达 100 万即同会话回锚）并捕获 `2200H` 溢出自愈；④ 新增 `alarm_repair_sequence()` + `scripts/repair_sequence.py` 与 `scripts/interrupt_recovery_test.py`（44 项断言，含中断残留注入、稳定 pid、正常切换） |
| 撞号/写入失败 → 整批历史不入库 | 批次全部行在**单个事务**内 `executemany INSERT`，任一异常 `ROLLBACK`；批次状态落 `rolled_back`（撞号，SQLSTATE 23505 / 预检冲突）或 `failed`（其它写入错误）；已提交在线告警不受影响 |
| 补录后历史按原号可查 | `GET /api/alarms/<原编号>`、页面查询框、最新告警表均可；历史行 `source='history'` 并带 `batch_id` |
| 原有连接接下来的新号 > 批次最大主键 | 高水位闸门表 `alarm_seq_gate.floor_id`（单调推进）+ `alarm_next_id()` 的旧缓存重锚协议，见第 3 节；自测在补录前后用**同一批未关闭连接**验证 |
| Docker Compose 启动 | 根目录 `docker-compose.yml`：`db`（带健康检查、命名卷、首启自动执行 schema）+ `web`（构建 `backend/`，gunicorn 单 worker 多线程，带健康检查），另含 `test`/`demo` profile 的一次性容器 |
| 收尾自测并说明结果 | `backend/scripts/selftest.py`：**71 项断言全过**（三轮，含持久库重复运行）；本次修复后在最终代码上复跑仍 **71/71**。新增 `backend/scripts/interrupt_recovery_test.py`：**44 项断言全过**（连续两轮 + 全新库终验），专测“近 BIGINT 批次中断后在线写入 + 一次正常切换”；另有 `scripts/repair_sequence.py` 事故修复 CLI。详见第 7 节 |

---

## 2. 快速开始（Docker Compose）

```bash
# 在仓库根目录 /workspace
docker compose up -d --build

# 等 db / web 健康后
open http://localhost:8000        # 补录页（同时映射了 http://localhost:5000）
```

- 首次启动时，PostgreSQL 官方镜像会自动执行挂载到
  `/docker-entrypoint-initdb.d/01_schema.sql` 的 `backend/app/schema.sql`
  （建表、`CACHE 20` 序列、闸门表、`alarm_next_id()` 函数）。
  Flask 启动时还会幂等执行同一脚本（`CREATE ... IF NOT EXISTS` /
  `CREATE OR REPLACE`），所以对已存在的数据卷也安全。
- 数据持久化在命名卷 `alarm-backfill-pgdata`。
- 停止：`docker compose down`；连数据一起清空：`docker compose down -v`。

运行端到端验收自测（容器内自带 psycopg2 + requests，会自建两条直连常驻连接）：

```bash
docker compose --profile test run --rm selftest
# 期望结尾：自测结果：PASS=71  FAIL=0，退出码 0
```

双连接剧情演示（网页同款 API + 两条直连常驻连接）：

```bash
docker compose --profile demo run --rm demo
```

本次缺陷的专项回归（近 BIGINT 批次中断残留注入 + 失败提交序列不动 +
两条常驻槽位 pid 不变继续写入 + 中毒自愈 + 一次正常切换）：

```bash
docker compose --profile recovery run --rm recovery
# 期望结尾：中断恢复演练结果：PASS=44  FAIL=0，退出码 0
```

旧版本遗留的序列污染库（序列已被泄漏 setval 推到 MAXVALUE 附近）可显式修复：

```bash
docker compose --profile recovery run --rm repair
# 或宿主机直连：python backend/scripts/repair_sequence.py --dsn $DATABASE_URL
```

宿主机直连数据库（compose 已把 5432 映射到宿主）使用 CLI 采集器：

```bash
export DATABASE_URL=postgresql://alarm:alarmpass@127.0.0.1:5432/alarmdb
python backend/scripts/persistent_writer.py --slot 1 status
python backend/scripts/persistent_writer.py --slot 1 write --n 3
python backend/scripts/persistent_writer.py --slot 2 next --n 5
```

> 依赖：`backend/requirements.txt`（Flask 3.0.3、psycopg2-binary 2.9.9、
> gunicorn 23.0.0、requests 2.32.3）。CLI 与演示脚本只需要 psycopg2 / requests。

---

## 3. 关键机制：带缓存序列 + 高水位闸门 + 旧连接重锚

### 3.1 为什么不能只在补录时 `setval`

PostgreSQL 序列的 `CACHE n` 是**后端会话级**缓存：一个会话第一次 `nextval` 时，
序列元组一次性前进 `n`，把整块号段留在该会话内存里逐个发放。实测（PG 15，
两条持久 psycopg2 连接，`CACHE 20`）：

```text
A #1 -> 1 ; A #2 -> 2          # A 会话缓存了 1..20，序列元组 last_value=20
B: SELECT setval('alarm_id_seq', 5000, true)
A #3 -> 3                      # ← 跨会话 setval 清不掉 A 的内存缓存，仍发旧号！
A #4 -> 4
A 自己再执行 setval(...,5000) 后，A 的下一个 nextval -> 5001   # 同会话 setval 立即刷新本后端缓存
```

如果补录批次最大原号是 `M`（例如旧库编号 817982），仅靠补录事务里的
`setval(seq, M)`，那些**早已建立、正持有低号缓存块的常驻连接**接下来仍可能发出
`3、4…`，既可能与批次中的原号撞主键，也违反「新号必须高于批次最大主键」。

### 3.2 切换协议（`schema.sql` 中的 `alarm_next_id()`）

所有在线写路径（网页槽位、CLI、演示、自测）都通过该函数取号：

1. `PERFORM pg_advisory_xact_lock(881726354810293847)` —— 与补录提交
   `commit_batch()` 使用**同一把事务级咨询锁**，使「发号」与「切换」线性化；
   冲突方阻塞等待（事务都很短，即工单允许的「短暂等待」），锁随事务提交释放。
2. 读闸门 `alarm_seq_gate.floor_id`（历次成功补录批次最大主键的单调最大值）。
3. `v_id := nextval('alarm_id_seq')`（真正使用 `CACHE 20` 的带缓存序列）。
4. 若 `v_id > floor`，直接返回（快路径，绝大多数请求无额外开销）。
5. 否则说明**本会话仍持有切换前的旧缓存块**：在同一会话内
   `setval(seq, GREATEST(floor, 序列当前 last_value), true)` 重新锚定
   （实测同会话 `setval` 会立即刷新本后端序列缓存；取 `GREATEST` 保证不回拨
   共享序列），然后循环 `nextval` 直到号严格大于 `floor`。被舍弃的残余旧号
   成为**跳号**——这是工单明确允许的。

补录提交事务（`app/services.py:commit_batch`）内按序完成——**事务内只动
事务表，绝不调用 `setval/nextval`**：

```text
BEGIN;
  SELECT pg_advisory_xact_lock(<同一个 key>);     -- 等在途在线写入事务结束
  -- 锁内撞号预检（友好报错）+ 全部批次行 INSERT（PK 约束是最终兜底）
  INSERT INTO alarms (...) VALUES (...整批...);
  UPDATE alarm_seq_gate SET floor_id = greatest(old_floor, 批次max_id), epoch = epoch+1;
  UPDATE backfill_batches SET status='committed', ...;
COMMIT;                                            -- 历史行与闸门同时 durable
-- ↓↓↓ 仅在 COMMIT 成功之后，独立短事务（最佳努力，失败不影响入库）↓↓↓
BEGIN;
  SELECT pg_advisory_xact_lock(<同一个 key>);
  SELECT setval('alarm_id_seq', greatest(seq.last_value, 新floor), true);
  UPDATE backfill_batches SET check_report = check_report || '{"sequence_position": ...}';
COMMIT;
```

为什么把 `setval` 移出提交事务是本次修复的核心：PostgreSQL 的序列推进
（`nextval`/`setval`）**不是事务性的**——即使外层事务 `ROLLBACK` 或后端
进程被 kill，已经生效的序列位置也不会撤销（已在 PG 15.18 实测，见 3.4）。
旧实现把 `setval(seq, M≈近BIGINT上限)` 放在提交事务里，一旦“setval 之后、
COMMIT 之前”中断（worker 被杀、连接断开、请求超时、容器重启），就会出现：
批次行与闸门随事务回滚（历史没入库、floor 仍是旧值），而序列永久停在
`M` 附近 → 在线发号要么吐出一串 ~9.22e18 的巨号，要么直接
`2200H sequence_generator_limit_exceeded`。移出后，失败/中断的提交根本
不会执行任何序列语句，“失败批次的原号耗不掉原本可用的在线号段”。

任一事务内语句失败 → `ROLLBACK`，批次明细（暂存表 `backfill_items` 中已提交的
暂存记录保留）与告警表都不会留下本批数据；另开短事务把批次状态写成
`rolled_back` / `failed` 并记录错误，页面可见。若提交后前锚步骤失败，
批次仍是成功的，`alarm_next_id()` 的闸门重锚协议会在第一次在线取号时
把所有会话重新锚到 floor 之上。

### 3.3 实测编号轨迹（全新库，selftest 第 1 轮，M1=2001320103，M2=2001620103）

预热阶段（切换前，序列从 1 开始，CACHE 20 块隔离）：

```text
直连 C1 连发两号: 1, 2        （持有块 1..20）
直连 C2 首发:     21           （持有块 21..40）
Web slot-1 写入:  41           （Flask 进程内常驻连接，块 41..60）
Web slot-2 写入:  61           （块 61..80）
```

B1（5 条历史，最大原号 M1=2001320103）原子入库后，**四条全程未关闭的连接**再写：

```text
原直连 C1 -> 2001320104   （旧缓存号 <= M1，函数内重锚到 M1，取 M1+1，新块到 ...123）
原直连 C2 -> 2001320124   （读到 C1 块尾，锚到 ...123，取 ...124）
Web slot-1 -> 2001320144
Web slot-2 -> 2001320164
全新连接 C3 -> 2001320184
```

B2（更高水位 M2=2001620103）后，同样的旧连接再次验证：

```text
C1 -> 2001620104   C2 -> 2001620124   slot-1 -> 2001620144   slot-2 -> 2001620164
```

所有新号严格大于对应批次最大主键；块边界按 `CACHE 20` 整齐错开，中间是大段跳号。

### 3.4 本次缺陷现场：近 BIGINT 上限批次中断 → 序列耗尽（修复前后实测）

事故批次最大原号取 `M_BIG = 9223372036854775800`（= `BIGINT_MAX-7`）。
在**修复前代码** + 全新库上按真实链路复现（脚本 `/tmp/repro/baseline_incident.py`，
日志 `/tmp/run/baseline_repro.log`）：

```text
Web slot-1 预热写入 -> #1 (pid 374，缓存块 1..20)
Web slot-2 预热写入 -> #21 (pid 375，缓存块 21..40)；序列元组 last_value=40
近上限批次 B-BASELINE-INCIDENT-45623 暂存+核对通过（3 条，max=M_BIG）
复刻“最终提交前中断”：BEGIN; setval(alarm_id_seq, M_BIG, true); ROLLBACK;
  -> ROLLBACK 后 last_value 仍为 9223372036854775800（序列推进非事务性！）
  -> 闸门仍为 (floor=0, epoch=0)；alarms 中本批 3 行计数 = 0
slot-1 逐个取号耗尽旧缓存后，从中毒元组发出巨号：
  #20..#26 -> 9223372036854775801 … 9223372036854775807(=MAX)
全新直连连接立即发号 -> psycopg2.errors.SequenceGeneratorLimitExceeded:
  nextval: reached maximum value of sequence "alarm_id_seq" (9223372036854775807)  [SQLSTATE 2200H]
GET /api/alarms/9223372036854775800 -> 404（历史确未入库）；批次仍在页面列表(status=checked)
```

修复后（同一事故残留态也做了升级恢复验证，见第 7 节），`alarm_next_id()`
在取号前发现 `last_value - GREATEST(floor, max(alarms.id)) = ~9.22e18 > 1_000_000`，
立即在本会话 `setval` 回锚到安全点并刷新缓存。专项回归
`scripts/interrupt_recovery_test.py`（44 项断言，日志
`/tmp/run/recovery_run1.log`）关键轨迹：

```text
场景A 近上限批次撞号 409：提交前后 last_value 80 -> 80（完全不变），闸门 0/0 不变；
      近上限两行 0 入库；slot-1/slot-2 同 pid(552/553) 写入 -> #2/#22；D1/D2/D3 -> 42/62/81
场景B 再次注入 setval(M_BIG) 残留：
      原 slot-1（pid 552 不变）首次写入即自愈 -> #82（正常号段）
      原 slot-2（pid 553 不变）取号 -> #23（旧缓存继续用）
      D1/D2/全新 D4 -> 43/63/102；近上限巨号入库行数 = 0；序列回到 last_value=121
      alarm_repair_sequence() -> (seq_before=...5800, anchor=102, seq_after=102, repaired=t)
场景C 正常切换 M_OK=5466543（核对期间 6 次并发槽位写入全成功）：
      提交后 report.sequence_position=5466543；闸门 epoch 0->1、floor=5466543
      同一批未关闭连接：D1 -> 5466544(=M+1)  D2 -> 5466564(=M+21)
      Web slot-1(pid 552) -> 5466584(=M+41)  slot-2(pid 553) -> 5466604(=M+61)
      全新 D5 -> 5466624(=M+81)；slot-1 连续取号 5466585/5466586；编号全局唯一
结果：PASS=44 FAIL=0（同库第二轮、全新库终验均 44/44）
```

另有真实故障注入（`/tmp/repro/kill_commit_test.py`，日志 `/tmp/run/kill_commit.log`）：
3000 行贴近上限批次提交途中，轮询 `pg_stat_activity` 在其执行
`INSERT INTO alarms` 时 `pg_terminate_backend` 切断提交后端——HTTP 500、
3000 行 0 入库、序列 `8846595 -> 8846595`、闸门不变；两条 Web 槽位后端
pid 552/553 未受影响，继续写入 `#8846596/#8846616`；随后一次正常切换
`M=9046672` 成功，slot-1 新号 `9046673 = floor+1`，原号可查（10/10 断言通过）。

> 边界说明：若一个**成功提交**的批次最大原号本身就贴着 BIGINT 上限
> （例如 `MAX-7`），闸门会合法地把在线水位推到那里，只剩个位数号码，
> 在线序列最终仍会到顶——这是 BIGINT 号段的物理极限，不在“失败批次耗号”
> 缺陷范围内；本修复保证的是**失败/中断批次绝不推进序列**，以及正常
> 水位（百万/十亿级）切换后旧连接立即越过新水位。

---

## 4. 网页使用说明

1. 打开 `http://localhost:8000/`。
2. **补录**：在「提交历史告警批次」文本框粘贴 JSON（数组或 `{"items":[...]}`），
   可点「填入示例」。每条含 `id`（旧库原主键，必填，正整数且在 BIGINT 内）与
   `title`（必填），可选 `severity`、`alarm_time`（ISO8601/epoch）、`payload`（对象）。
   - 「① 暂存批次」：校验结构后写入 `backfill_batches/items`，状态 `received`；
   - 「② 提交并核对」：暂存后执行撞号核对，展示冲突编号；
   - 「③ 提交并原子入库」：暂存 → 核对 → 单事务提交并切换发号；
   - 下方批次列表可随时对任意批次「核对 / 入库 / 查看」，详情含逐条明细与报告。
3. **在线采集控制台**：右侧两张槽位卡片即 Flask 进程的两条常驻连接，显示
   连接状态、PostgreSQL backend pid、累计写入/取号数、最近发出编号；
   填标题选级别后「写入新告警」（返回序列发出的编号并入库）或「取号（不写入）」
   （消耗一个序列号、制造跳号）；「重连」可重建该槽位连接。
   状态每 5 秒静默刷新（不打断输入）。
4. **原号查询**：输入旧编号（如示例中的 `50001` 或自测批次号）即可查到历史告警；
   「最新告警」表点击任意行也会回填查询。

---

## 5. HTTP API 速览

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/` | 补录页 |
| GET | `/api/health` | 健康检查（含 DB `SELECT 1`） |
| GET | `/api/sequence` | 序列 `last_value/cache_size`、闸门 `floor_id/epoch`、告警计数 |
| GET | `/api/alarms?limit=50&source=history\|online&slot=slot-1` | 告警列表（按 id 倒序） |
| GET | `/api/alarms/<id>` | **按原编号查告警**，不存在 404 |
| POST | `/api/batches` | 创建并暂存批次；body `{"batch_no?","submitted_by?","items":[...]}`；结构非法 400 |
| GET | `/api/batches?limit=50` | 批次列表 |
| GET | `/api/batches/<uuid>` | 批次详情（含 items、check_report、error） |
| POST | `/api/batches/<uuid>/check` | 撞号核对，返回 `{valid, collision_ids, ...}` |
| POST | `/api/batches/<uuid>/commit` | 原子入库+切换；成功 200 `committed`；撞号 409；其它失败 500（均已整批回滚） |
| GET | `/api/online/slots` | 两条常驻连接状态 |
| POST | `/api/online/slots/1\|2/write` | 经该常驻连接写入一条在线告警，body `{"title?","severity?","payload?"}` |
| POST | `/api/online/slots/1\|2/next` | 经该常驻连接取号不写入 |
| POST | `/api/online/slots/1\|2/reconnect` | 重建该槽位连接 |

curl 示例：

```bash
# 提交并直接入库一个带原主键的批次
curl -s -X POST http://localhost:8000/api/batches \
  -H 'Content-Type: application/json' \
  -d '{"batch_no":"B-WO-20261203-01","items":[
        {"id":50001,"title":"旧库核心交换机端口抖动","severity":"warning",
         "alarm_time":"2026-11-20T08:30:00+08:00","payload":{"ticket":"WO-100231"}},
        {"id":50100,"title":"旧库机房温度告警","severity":"info"}]}'
# 假设返回 batch.id = <uuid>，随后：
curl -s -X POST http://localhost:8000/api/batches/<uuid>/commit
curl -s http://localhost:8000/api/alarms/50001
# 用常驻槽位写一条在线告警，查看序列发出的编号
curl -s -X POST http://localhost:8000/api/online/slots/1/write \
  -H 'Content-Type: application/json' -d '{"title":"在线采集验证","severity":"critical"}'
```

---

## 6. 代码与目录结构

```
/workspace
├── docker-compose.yml          # db(postgres:16-alpine) + web(Flask/gunicorn) + selftest/demo profile
├── .env.example
├── .gitignore
├── README.md
└── backend/
    ├── Dockerfile              # python:3.12-slim，装 requirements，拷 app/scripts
    ├── requirements.txt
    ├── gunicorn.conf.py        # 单 worker + gthread 16 线程（保证进程内恰有两条槽位连接）
    ├── .dockerignore
    ├── app/
    │   ├── __init__.py
    │   ├── config.py           # DATABASE_URL / 锁键 / 严重级别等
    │   ├── db.py               # 连接、短事务、schema 幂等引导、JSON 序列化
    │   ├── schema.sql          # 全部 DDL + alarm_next_id()（同时挂载给 PG 首启）
    │   ├── services.py         # 批次规范化/核对/原子提交/查询/序列状态
    │   ├── slots.py           # PersistentSlot ×2 的 SlotManager（常驻连接+线程锁）
    │   ├── routes.py          # Flask 蓝图与全部 JSON API
    │   ├── main.py            # create_app() 与 gunicorn 目标 app.main:app
    │   └── templates/
    │       └── index.html     # 补录页 + 双连接控制台 + 查询（内联 CSS/JS，无外部依赖）
    └── scripts/
        ├── persistent_writer.py   # 单条常驻连接 CLI：status/next/write
        ├── two_connections_demo.py# 双连接 × 补录切换剧情演示（含断言）
        ├── selftest.py            # 71 项端到端验收断言（原全套，修复后仍 71/71）
        ├── interrupt_recovery_test.py  # 【新增】中断近上限批次恢复 + 正常切换 44 项断言
        └── repair_sequence.py     # 【新增】旧污染库序列保守回锚修复 CLI（调 alarm_repair_sequence()）
```

设计取舍说明：

- **为什么 gunicorn 用 1 worker**：网页背后的「两条常驻连接」是进程内对象；
  单 worker + 多线程让 `/api/online/slots` 与页面按钮操作的就是这两条连接，
  每条连接用一把 `threading.RLock` 串行化使用（psycopg2 连接不能跨线程并发使用）。
  如需多 worker，可把槽位改为每 worker 一对，或把采集器独立为常驻进程。
- **历史行不经过序列**：补录直接显式插入原主键，序列只负责在线新号；
  切换时把序列推过批次最大号，二者各司其职。

---

## 7. 自测情况（已实际执行）

> 说明：本次构建沙箱内**没有 Docker 守护进程**（无 docker CLI/socket，
> 且禁止 user namespace，无法起 rootless dockerd），因此未能在沙箱内
> 真正 `docker compose up`。作为等价验证，我在沙箱内下载了解包即用的
> **PostgreSQL 15.20 二进制**（端口 55432）与 Python 3.11 venv
> （Flask 3.0.3 / psycopg2-binary 2.9.9 / gunicorn 23.0.0 / requests 2.32.3，
> 与镜像 requirements 同版本），用 `python -m app.main` 与
> `gunicorn -c gunicorn.conf.py app.main:app` 两种方式启动同一套代码完成全部实测；
> 并用官方 Docker CLI 27.5.1 + Compose v2.32.4 执行
> `docker compose config --quiet`（含 `--profile test/demo` 渲染）确认编排合法、
> 构建上下文/端口/环境/profile 均正确。Dockerfile 所用依赖与本地 venv 一致、
> 启动目标已由 gunicorn 实测。

执行的验证：

1. `python -m py_compile` 全部 Python 文件通过；页面内联 JS 经 `node --check` 通过。
2. `schema.sql` 在空库上由 Flask 启动幂等执行成功：4 张表、`alarm_id_seq CACHE 20`、
   闸门单行、`alarm_next_id()` 函数均创建；二次启动（重启进程）无报错。
3. 序列缓存语义实验（两条持久 psycopg2 连接）确认了「跨会话 setval 不清旧缓存、
   同会话 setval 立即重锚」，协议据此设计。
4. **`scripts/selftest.py` 三轮**：
   - 全新空库第 1 轮：**PASS=71 / FAIL=0**（日志 `/tmp/tooling/selftest_run1.log`）；
   - 同库第 2 轮：70/71，唯一失败是测试脚本自身的跳号断言假设（在已有高水位的
     持久库上误用「本次早期号一定很小」），产品行为全部正确；已修正断言为
     与运行历史无关的跨度检查；
   - 同库第 3 轮：**PASS=71 / FAIL=0**，证明脚本与系统可在持续运行的库上重复验收。
   覆盖项包括：健康/页面元素、CACHE=20、双直连会话与 Web 双槽位写入及号段隔离；
   非法批次 400（坏 id/空标题/空 items/负数）；撞号批次核对报冲突、提交 409、
   整批 3 行（含两条附带行）全部不存在、状态 `rolled_back`、撞掉的在线行仍可查；
   B1 五条历史按原号 HTTP 可查且 `source=history/batch_id` 正确；
   四条旧连接在两次水位切换后的新号全部严格大于当次批次最大主键；
   600 条批次核对期间 20 次并发在线写入全部成功且编号唯一；
   两个批次并发提交同一编号时恰好一个成功、败者 `rolled_back` 且其独有行不存在；
   撞已入库历史号同样整批回滚；闸门 epoch 单调增加、计数一致、跳号跨度可观测。
5. `scripts/two_connections_demo.py` 实测通过：A/B 两连接先写 `1118103/1118123`
   一类缓存号，补录 max=8831109 后**不重连**再写得到 `8831110 / 8831130`，
   原号 `GET /api/alarms/8831109` 命中历史行，退出码 0。
6. `persistent_writer.py` 实测：`status` 正确显示 pid/序列/闸门；
   `next --n 3` 连续取号 `1118063..1118065`；`write --n 2` 写入 `#1118083/#1118084`。
7. gunicorn 生产启动方式（`gunicorn -c gunicorn.conf.py app.main:app`，gthread）
   在 8001 端口健康检查通过、schema 引导成功；Flask 运行日志无 Traceback、无 5xx。
8. `docker compose config` 校验通过，4 个服务（db/web/selftest/demo）渲染正确。

### 在装有 Docker 的环境里复跑验收

```bash
docker compose up -d --build
docker compose --profile test run --rm selftest          # 期望 PASS=71 FAIL=0
docker compose --profile recovery run --rm recovery       # 期望 PASS=44 FAIL=0
docker compose --profile demo run --rm demo               # 期望“演示结果: 全部通过”
```

### 本次缺陷修复轮实测（2026-12-04，本工作区实际执行）

> 本沙箱仍**没有 Docker 守护进程**（无 docker/socket、无 root、user namespace
> 被禁，`unshare -U` 返回 Operation not permitted），无法真正 `docker compose up`。
> 作为等价验证：从 Debian 官方池下载并解包 `postgresql-15_15.18` 服务端 deb
> （依赖的 libpq/ssl/icu 系统已具备），在 `/tmp/pg15root` 起便携 PG（端口
> 55432，与 compose 同款库/角色）；用 pip 安装与 `backend/requirements.txt`
> 同版本的 Flask 3.0.3 / psycopg2-binary 2.9.9 / gunicorn 23.0.0 /
> requests 2.32.3；**用 Dockerfile 里同一条启动命令**
> `gunicorn -c gunicorn.conf.py app.main:app`（单 worker + gthread 16）
> 分别在 8000 / 18000 / 18002 / 18003 端口起固定代码实例完成全部实测。
> 另下载官方 Docker CLI 27.5.1 + Compose v2.32.4 执行
> `docker compose config`（默认与 `--profile test/recovery/demo`）全部通过。

执行结果（日志在沙箱 `/tmp/run/`，关键数字如下）：

1. **修复前复现**（`baseline_incident.py` 打原基线代码 + 独立库 `alarm_base`）：
   完整复现工单症状——中断残留 `setval(...,9223372036854775800)` 跨 ROLLBACK
   保留；旧 slot 耗尽缓存后发出 `...5801.. ...5807(=MAX)` 巨号；全新连接
   `2200H reached maximum value`；近上限批次 0 行入库、批次仍在页面列表
   （`B-BASELINE-INCIDENT-45623 status=checked`）、原号 404。
2. **修复后专项回归** `scripts/interrupt_recovery_test.py`：
   - 全新库（`alarm_final`，最终交付代码）：**PASS=44 / FAIL=0**
     （`/tmp/run/recovery_final.log`）；
   - 主验证库 `alarm_fix` 第一轮 **44/44**（`recovery_run1.log`）、
     同库第二轮（持久库重复执行）**44/44**（`recovery_run2.log`）。
   覆盖：近 BIGINT 批次被拒/暂存/核对/409 全链路；失败提交前后序列
   `last_value` 逐值不变、闸门不变；近上限行 0 入库；Web 两槽位与两条
   直连常驻连接 **backend pid 全程不变**；注入中断残留后首次取号即自愈、
   无巨号入库；`alarm_repair_sequence()` 回锚正确；核对期间 6 次并发写入
   全成功；正常切换后五类未关闭/新连接编号全部 > 闸门 floor 且全局唯一。
3. **原全套自测不回归**：固定代码 + 全新库 `alarm_selftest` 跑
   `scripts/selftest.py`：**PASS=71 / FAIL=0**（`/tmp/run/selftest_fixed_run1.log`），
   含 600 条核对并发 20 写、并发提交一胜一败、两次高水位切换后旧连接不变量等。
4. **双连接演示** `two_connections_demo.py`（`:8000/alarm_fix`）：
   批次 max=8846515 成功入库（`sequence_position=8846515`）；A/B 两连接
   不重连得 `8846516 / 8846536`（=M+1 / M+21），原号 `GET /api/alarms/8846515`
   命中 history，“演示结果: 全部通过 ✅”（`demo_fixed.log`）。
5. **CLI 采集器** `persistent_writer.py`：`status` 正确显示 pid/序列/闸门；
   `next --n 3` → 8846556..8846558；`write --n 2` → #8846576/#8846577。
6. **事故库升级恢复**：把固定代码实例指向已被基线复现污染的 `alarm_base`
   （序列 `last_value=9223372036854775807=MAX`、gate=0/0、仅 3 条低号在线行、
   事故批次仍 `checked`）；新版 schema 幂等升级后跑
   `repair_sequence.py`：`MAX -> 锚点 22`（repaired=true）；经修复后 Web
   槽位 API 写入 `#23`（pid 811）、slot-2 `#43`，序列回到 62；事故批次
   仍可在 `/api/batches` 查看、近上限原号仍 404（`repair_alarm_base.log`、
   `/tmp/run/web_walkthrough.log`）。
7. **真实中断故障注入** `kill_commit_test.py`：3000 行近上限批次提交途中
   `pg_terminate_backend` 切断提交后端（观测到正在执行 `INSERT INTO alarms`）；
   结果 10/10 符合预期（`kill_commit.log`）：HTTP 500、3000 行 0 入库、
   序列与闸门不变、health 恢复、原槽位 pid 552/553 不变继续写
   `#8846596/#8846616`、其后正常切换 M=9046672 成功且 slot-1 得 `9046673`。
8. **原网页核对**：`GET /` 200 且为更新后页面（新页脚含修复说明与新脚本名）；
   页面全部数据接口（批次列表/详情、原号查询、槽位状态、序列状态）在
   `:8000` 实测输出符合预期（`/tmp/run/web_walkthrough.log`）；内联 JS 经
   `node --check` 通过；全部 Python 文件 `py_compile` 通过；各 gunicorn
   日志无 Traceback/5xx。
9. **编排校验**：官方 Docker Compose v2.32.4 `config` 对默认及
   `test/recovery/demo` profile 均渲染成功，6 个服务、构建上下文
   `./backend`、新脚本命令正确；`docker-compose.yml` 经 YAML 解析合法。

---

## 8. 边界与未完成事项（如实说明）

- **本轮仍未在真实 Docker 守护进程中 `up` 过**：本沙箱无 docker 命令/
  socket、无 root/sudo、`unshare -U` 被禁（无法起 rootless dockerd）。
  已做的等价与编排验证：① 官方 Docker CLI 27.5.1 + Compose v2.32.4
  `docker compose config`（默认及 `test/recovery/demo` 三个 profile）全部
  通过；② 用 Debian 官方 `postgresql-15.18` 服务端 deb 解包的便携 PG
  （端口 55432）+ 与 `requirements.txt` 同版本 Python 依赖 + Dockerfile
  中同一条 gunicorn 启动命令，跑通了全部 71 项原自测、44 项新恢复演练、
  双连接演示、CLI、事故库修复与真实中断注入。SQL 仅用 PG 15/16 通用
  特性（`gen_random_uuid()` 在 PG13+ 为核心函数）。`postgres:16-alpine`
  镜像拉取、容器健康检查/卷挂载/`recovery` 一次性容器的端到端效果，
  需在有 Docker 的环境执行第 2、7 节命令做最终确认（预期
  selftest 71/71、recovery 44/44）。
- **未做真实浏览器点击测试**：环境无浏览器；页面已由 `node --check`
  校验内联 JS、`GET /` 与页面依赖的全部 API 经自动化/脚本断言覆盖，
  并在 `:8000` 上按页面真实调用顺序走查了批次列表/详情/原号查询/
  槽位写入/序列状态（日志 `/tmp/run/web_walkthrough.log`）；
  DOM 交互（按钮/5 秒轮询/输入保留）建议在浏览器里顺手点一遍。
- **BIGINT 物理极限的边界**：本修复保证失败/中断的近上限批次不推进
  序列；但若一个近 `MAXVALUE` 的批次**成功**提交，闸门合法地把在线
  水位推到该值，剩余号码（含 CACHE 块）耗尽后在线发号仍会报
  `2200H`——这是 BIGINT 号段耗尽，需改用更大号段策略（如分区/字符串
  编号/独立在线序列），不在本工单范围内。专项演练的正常切换水位
  （5M~9M、2.0G 级）均远离上限。
- **硬中断后的批次终态**：若提交时整个 gunicorn worker 被 SIGKILL/
  容器被强杀，`_mark_batch_terminal` 来不及执行，批次会停在
  `received/checked`（页面仍可见、可再次「入库」；提交路径对
  `committed` 幂等，撞号/约束兜底不变）。连接级中断（如本次
  `pg_terminate_backend` 注入）下主事务必然回滚、序列不受影响。
- 未引入鉴权/多用户与 HTTPS：这是内网工单补录工具的最小完整实现；
  若要上生产，建议在前置网关加认证、给 `DATABASE_URL` 用密钥管理、
  并把 gunicorn worker/线程数按容量调整（注意多 worker 时槽位连接的归属）。
- 批次 JSON 目前通过文本框粘贴/文件方式可由浏览器另存后粘贴；未做专门的
  CSV/Excel 上传解析（API 的 `items` 结构可直接被任何上游系统调用）。
- 本次修复的全部改动都在工作区（`schema.sql`、`services.py`、
  `templates/index.html`、`docker-compose.yml` 改动 + 两个新脚本 +
  本 README），**尚未创建 git 提交**（用户未要求提交；且当前仓库索引
  为空、HEAD 为初始归档提交）；如需我可以按分支提交并附 Co-Authored-By。
