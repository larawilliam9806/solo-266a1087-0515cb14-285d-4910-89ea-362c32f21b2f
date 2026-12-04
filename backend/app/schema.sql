-- =============================================================================
-- 旧库告警补录 + 在线采集发号  schema (PostgreSQL 15/16)
-- 本脚本幂等：Docker 首次初始化时由 /docker-entrypoint-initdb.d 执行一次，
-- Flask 启动时也会执行一次（CREATE ... IF NOT EXISTS / CREATE OR REPLACE）。
-- =============================================================================

-- ---------------------------------------------------------------------------
-- 告警主表
--   id 即“告警编号”：
--     * 历史补录行：使用旧库原主键，显式写入，不经过序列；
--     * 在线采集行：由带缓存的序列 alarm_id_seq 发号（经 alarm_next_id()）。
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS alarms (
    id           BIGINT       PRIMARY KEY,
    source       TEXT         NOT NULL DEFAULT 'online'
                 CHECK (source IN ('history', 'online')),
    title        TEXT         NOT NULL,
    severity     TEXT         NOT NULL DEFAULT 'info'
                 CHECK (severity IN ('critical', 'warning', 'info', 'debug')),
    alarm_time   TIMESTAMPTZ  NOT NULL DEFAULT now(),
    payload      JSONB        NOT NULL DEFAULT '{}'::jsonb,
    writer_slot  TEXT,                              -- 在线写入所用常驻连接槽位
    batch_id     UUID,                              -- 历史补录来源批次
    created_at   TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_alarms_alarm_time ON alarms (alarm_time DESC);
CREATE INDEX IF NOT EXISTS idx_alarms_source      ON alarms (source);
CREATE INDEX IF NOT EXISTS idx_alarms_batch       ON alarms (batch_id);
CREATE INDEX IF NOT EXISTS idx_alarms_slot        ON alarms (writer_slot);

-- ---------------------------------------------------------------------------
-- 带缓存的发号序列：CACHE 20 —— 每个后端会话一次预留 20 个号，
-- 缓存耗尽才回表取新号段；切换推进时未用完的号段自然形成跳号（允许）。
-- ---------------------------------------------------------------------------
CREATE SEQUENCE IF NOT EXISTS alarm_id_seq
    AS BIGINT
    INCREMENT BY 1
    MINVALUE 1
    MAXVALUE 9223372036854775807
    START WITH 1
    CACHE 20
    NO CYCLE;

-- ---------------------------------------------------------------------------
-- 发号切换高水位闸门（单行表）
--   floor_id : 最近一次【成功提交】补录批次最大主键的单调最大值；在线新号
--              必须严格大于它。失败/中断的批次从不推进闸门。
--   epoch    : 切换代号，每次成功补录 +1，便于观测切换次数。
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS alarm_seq_gate (
    id          SMALLINT     PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    floor_id    BIGINT       NOT NULL DEFAULT 0,
    epoch       BIGINT       NOT NULL DEFAULT 0,
    updated_at  TIMESTAMPTZ  NOT NULL DEFAULT now()
);
INSERT INTO alarm_seq_gate (id, floor_id, epoch)
VALUES (1, 0, 0)
ON CONFLICT (id) DO NOTHING;

-- ---------------------------------------------------------------------------
-- 补录批次与批次明细（提交时先暂存，核对/入库都围绕这两张表）
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS backfill_batches (
    id            UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    batch_no      TEXT         NOT NULL UNIQUE,
    submitted_by  TEXT         NOT NULL DEFAULT 'web',
    status        TEXT         NOT NULL DEFAULT 'received'
                  CHECK (status IN
                      ('received', 'checked', 'committed', 'rolled_back', 'failed')),
    item_count    INTEGER      NOT NULL DEFAULT 0,
    valid_count   INTEGER      NOT NULL DEFAULT 0,
    min_id        BIGINT,
    max_id        BIGINT,
    check_report  JSONB        NOT NULL DEFAULT '{}'::jsonb,
    error         TEXT,
    created_at    TIMESTAMPTZ  NOT NULL DEFAULT now(),
    checked_at    TIMESTAMPTZ,
    committed_at  TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS backfill_items (
    id          BIGINT       GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    batch_id    UUID         NOT NULL REFERENCES backfill_batches (id) ON DELETE CASCADE,
    alarm_id    BIGINT       NOT NULL,
    title       TEXT         NOT NULL,
    severity    TEXT         NOT NULL DEFAULT 'info',
    alarm_time  TIMESTAMPTZ  NOT NULL DEFAULT now(),
    payload     JSONB        NOT NULL DEFAULT '{}'::jsonb,
    CONSTRAINT uq_backfill_items_batch_alarm UNIQUE (batch_id, alarm_id)
);
CREATE INDEX IF NOT EXISTS idx_backfill_items_batch ON backfill_items (batch_id);
CREATE INDEX IF NOT EXISTS idx_backfill_items_alarm ON backfill_items (alarm_id);

-- ---------------------------------------------------------------------------
-- 在线发号函数（两条常驻连接 / CLI / 自测脚本统一走这里）
--
-- 协议（修复“失败/中断的近上限补录耗尽在线号段”后）：
--   1. 先取与补录提交相同的咨询锁（key=SEQ_SWITCH_LOCK_KEY），
--      使“补录切换”和“在线取号”线性化；竞争方在锁上短暂等待。
--   2. 读闸门 floor_id（历次【成功提交】补录批次最大原号的单调高水位），
--      并计算安全锚点 v_safe = GREATEST(floor, max(alarms.id))：
--      回锚点永远不低于任何已入库主键，绝不会造成主键复用。
--   3. 【事故防护】读共享序列元组位置 last_value：正常情况下它只可能因
--      CACHE 块尾部（数十个号）或提交后前锚而略高于 v_safe。若它超出
--      v_safe 达 POISON_SLACK 以上，只可能是旧版本在补录事务内 setval
--      到接近 BIGINT 上限、事务中断/回滚后【非事务性序列推进残留】
--      （setval 的推进不受 ROLLBACK 影响——已在 PG15/16 实测）。此时在
--      本会话内 setval 回锚到 v_safe（同会话 setval 立即刷新本后端
--      CACHE 块），被舍弃的巨号段成为允许的跳号，在线发号立刻回到正常号段。
--   4. 调用带缓存的 nextval；若恰好撞上序列上限（SQLSTATE 2200H，中毒
--      较深、首个 nextval 即溢出），回锚 v_safe 后重试一次。
--   5. 若返回号 <= floor，说明本后端会话仍持有切换前分配的旧缓存块
--      （跨会话 setval 不会清掉别人的缓存）：在【同一会话】内 setval
--      重新锚定到 max(闸门高水位, 序列当前元组位置)（只前进、不后退），
--      随后循环取号直到严格高于 floor。被舍弃的残余旧号即跳号。
--
-- 关键不变量：补录的巨大原号只有在批次【成功提交】、闸门 floor 持久化后，
-- 才会通过闸门协议（或提交后的最佳努力前锚）推动发号；任何失败/中断的
-- 批次都不再移动共享序列。
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION alarm_next_id()
RETURNS BIGINT
LANGUAGE plpgsql
SET search_path = public
AS $$
DECLARE
    SEQ_SWITCH_LOCK_KEY CONSTANT BIGINT := 881726354810293847;
    -- 合法超前余量：CACHE=20 的块尾 + 少量并发预留，远小于近 BIGINT 上限
    -- 补录造成的 ~1e18 级跳跃；用差值比较避免 v_safe + slack 溢出 BIGINT。
    POISON_SLACK       CONSTANT BIGINT := 1000000;
    v_floor      BIGINT := 0;
    v_seq_last   BIGINT := 0;
    v_db_max     BIGINT := 0;
    v_safe       BIGINT := 0;
    v_anchor     BIGINT := 0;
    v_id         BIGINT;
BEGIN
    PERFORM pg_advisory_xact_lock(SEQ_SWITCH_LOCK_KEY);

    SELECT floor_id INTO v_floor FROM alarm_seq_gate WHERE id = 1;
    v_floor := COALESCE(v_floor, 0);

    SELECT COALESCE(max(id), 0) INTO v_db_max FROM alarms;
    v_safe := GREATEST(v_floor, v_db_max);

    -- 事故防护：识别并修复“失败/中断近上限补录”残留的巨型序列位置。
    SELECT last_value INTO v_seq_last FROM alarm_id_seq;
    IF v_seq_last - v_safe > POISON_SLACK THEN
        PERFORM setval('alarm_id_seq', v_safe, true);
        v_seq_last := v_safe;
    END IF;

    BEGIN
        v_id := nextval('alarm_id_seq');
    EXCEPTION
        WHEN SQLSTATE '2200H' THEN
            -- sequence_generator_limit_exceeded：序列已到 MAXVALUE。
            -- 回锚到安全位置后重试；若 v_safe 本身已贴近 BIGINT 上限
            -- （即一次成功的近上限补录），错误将在重试中继续抛出，
            -- 这属于 BIGINT 号段真正耗尽，而非补录失败事故。
            PERFORM setval('alarm_id_seq', v_safe, true);
            LOOP
                v_id := nextval('alarm_id_seq');
                EXIT WHEN v_id > v_floor;
            END LOOP;
            RETURN v_id;
    END;

    IF v_id > v_floor THEN
        RETURN v_id;
    END IF;

    -- 本会话缓存块落在补录区间内：重新锚定（只前进、不后退）。
    SELECT last_value INTO v_seq_last FROM alarm_id_seq;
    v_anchor := GREATEST(v_floor, COALESCE(v_seq_last, 0));
    PERFORM setval('alarm_id_seq', v_anchor, true);

    LOOP
        v_id := nextval('alarm_id_seq');
        EXIT WHEN v_id > v_floor;
    END LOOP;

    RETURN v_id;
END;
$$;

-- ---------------------------------------------------------------------------
-- 显式修复入口（运维脚本 scripts/repair_sequence.py 调用）：
-- 对已被旧版本泄漏 setval 污染的库执行一次保守回锚。
-- 锚点 = GREATEST(成功补录闸门 floor, alarms 现有最大 id)，保证不回退到
-- 任何已提交高水位之下、不与已入库主键冲突。返回修复前后观测值。
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION alarm_repair_sequence()
RETURNS TABLE(
    seq_before  BIGINT,
    gate_floor  BIGINT,
    db_max_id   BIGINT,
    anchor      BIGINT,
    seq_after   BIGINT,
    repaired    BOOLEAN
)
LANGUAGE plpgsql
SET search_path = public
AS $$
DECLARE
    SEQ_SWITCH_LOCK_KEY CONSTANT BIGINT := 881726354810293847;
    POISON_SLACK       CONSTANT BIGINT := 1000000;
    v_before   BIGINT;
    v_floor    BIGINT;
    v_dbmax    BIGINT;
    v_safe     BIGINT;
    v_after    BIGINT;
    v_repaired BOOLEAN := false;
BEGIN
    PERFORM pg_advisory_xact_lock(SEQ_SWITCH_LOCK_KEY);

    SELECT last_value INTO v_before FROM alarm_id_seq;
    SELECT COALESCE(floor_id, 0) INTO v_floor FROM alarm_seq_gate WHERE id = 1;
    SELECT COALESCE(max(id), 0) INTO v_dbmax FROM alarms;
    v_safe := GREATEST(v_floor, v_dbmax);

    IF v_before - v_safe > POISON_SLACK THEN
        PERFORM setval('alarm_id_seq', v_safe, true);
        v_repaired := true;
    END IF;

    SELECT last_value INTO v_after FROM alarm_id_seq;

    seq_before := v_before;
    gate_floor := v_floor;
    db_max_id  := v_dbmax;
    anchor     := v_safe;
    seq_after  := v_after;
    repaired   := v_repaired;
    RETURN NEXT;
END;
$$;

-- 补录提交时使用的同一把切换锁键，供应用层调用：
--   SELECT pg_advisory_xact_lock(881726354810293847);
-- 注意：补录【提交事务内】不再调用 setval —— 序列推进是非事务性的，
-- 只有批次成功 COMMIT 后才允许前锚序列（见 app/services.py）。
