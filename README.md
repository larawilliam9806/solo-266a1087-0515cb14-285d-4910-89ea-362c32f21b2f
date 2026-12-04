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
| 撞号/写入失败 → 整批历史不入库 | 批次全部行在**单个事务**内 `executemany INSERT`，任一异常 `ROLLBACK`；批次状态落 `rolled_back`（撞号，SQLSTATE 23505 / 预检冲突）或 `failed`（其它写入错误）；已提交在线告警不受影响 |
| 补录后历史按原号可查 | `GET /api/alarms/<原编号>`、页面查询框、最新告警表均可；历史行 `source='history'` 并带 `batch_id` |
| 原有连接接下来的新号 > 批次最大主键 | 高水位闸门表 `alarm_seq_gate.floor_id`（单调推进）+ `alarm_next_id()` 的旧缓存重锚协议，见第 3 节；自测在补录前后用**同一批未关闭连接**验证 |
| Docker Compose 启动 | 根目录 `docker-compose.yml`：`db`（带健康检查、命名卷、首启自动执行 schema）+ `web`（构建 `backend/`，gunicorn 单 worker 多线程，带健康检查），另含 `test`/`demo` profile 的一次性容器 |
| 收尾自测并说明结果 | `backend/scripts/selftest.py`：**71 项断言全过**（三轮，含持久库重复运行）；详见第 7 节 |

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

补录提交事务（`app/services.py:commit_batch`）内按序完成：

```text
BEGIN;
  SELECT pg_advisory_xact_lock(<同一个 key>);     -- 等在途在线写入事务结束
  -- 锁内撞号预检（友好报错）+ 全部批次行 INSERT（PK 约束是最终兜底）
  INSERT INTO alarms (...) VALUES (...整批...);
  SELECT setval('alarm_id_seq', max(seq.last_value, 批次max_id), true);
  UPDATE alarm_seq_gate SET floor_id = greatest(old_floor, 批次max_id), epoch = epoch+1;
  UPDATE backfill_batches SET status='committed', ...;
COMMIT;
```

任一语句失败 → `ROLLBACK`，批次明细（暂存表 `backfill_items` 中已提交的暂存记录
保留）与告警表都不会留下本批数据；另开短事务把批次状态写成 `rolled_back` /
`failed` 并记录错误，页面可见。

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
        └── selftest.py            # 71 项端到端验收断言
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
docker compose --profile test run --rm selftest     # 期望 PASS=71 FAIL=0
docker compose --profile demo run --rm demo         # 期望“演示结果: 全部通过”
```

---

## 8. 边界与未完成事项（如实说明）

- **未在真实 Docker 守护进程中 `up` 过**：本沙箱无 Docker 运行时且无权安装/启动
  （无 root、user namespace 被禁）。Compose 编排已用官方 CLI 校验，应用与数据库
  已用同版本组件在本地等价跑通；但 `postgres:16-alpine` 镜像拉取、容器内
  健康检查与卷挂载的端到端效果，需要在有 Docker 的环境执行上面的命令做最终确认。
  （SQL 仅使用 PG 15/16 通用特性，本地 PG 15.20 实测通过。）
- **未做真实浏览器点击测试**：环境无浏览器；页面逻辑通过 `node --check`
  语法校验与全部后端 API 的自动化断言覆盖，DOM 交互（按钮/轮询/输入保留）
  建议在浏览器里顺手点一遍。
- 未引入鉴权/多用户与 HTTPS：这是内网工单补录工具的最小完整实现；
  若要上生产，建议在前置网关加认证、给 `DATABASE_URL` 用密钥管理、
  并把 gunicorn worker/线程数按容量调整（注意多 worker 时槽位连接的归属）。
- 批次 JSON 目前通过文本框粘贴/文件方式可由浏览器另存后粘贴；未做专门的
  CSV/Excel 上传解析（API 的 `items` 结构可直接被任何上游系统调用）。
- 代码尚未创建 git 提交（工作区为全部新增文件）；如需我可以按分支提交。
