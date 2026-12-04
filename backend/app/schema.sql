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
--   floor_id : 最近一次成功补录批次的最大原主键；在线新号必须严格大于它。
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
-- 协议：
--   1. 先取与补录提交相同的咨询锁（key=SEQ_SWITCH_LOCK_KEY），
--      使“补录切换”和“在线取号”线性化；竞争方在锁上短暂等待。
--   2. 读闸门 floor_id，调用带缓存的 nextval。
--   3. 若返回号 <= floor_id，说明本后端会话仍持有切换前分配的旧缓存块
--      （跨会话 setval 不会清掉别人的缓存）。在【同一会话】内 setval
--      重新锚定到 max(闸门高水位, 序列当前元组位置)：
--        - 同会话 setval 会立即刷新本后端的序列缓存（已实测 PG15）；
--        - 取 max 保证不会把共享序列往回拨；
--      随后循环取号直到严格高于 floor_id。被舍弃的残余旧号即跳号。
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION alarm_next_id()
RETURNS BIGINT
LANGUAGE plpgsql
SET search_path = public
AS $$
DECLARE
    SEQ_SWITCH_LOCK_KEY CONSTANT BIGINT := 881726354810293847;
    v_floor      BIGINT := 0;
    v_seq_last   BIGINT := 0;
    v_anchor     BIGINT := 0;
    v_id         BIGINT;
BEGIN
    PERFORM pg_advisory_xact_lock(SEQ_SWITCH_LOCK_KEY);

    SELECT floor_id INTO v_floor FROM alarm_seq_gate WHERE id = 1;

    v_id := nextval('alarm_id_seq');
    IF v_id > v_floor THEN
        RETURN v_id;
    END IF;

    -- 本会话缓存块落在补录区间内：重新锚定（只前进、不后退）。
    SELECT last_value INTO v_seq_last FROM alarm_id_seq;
    v_anchor := GREATEST(COALESCE(v_floor, 0), COALESCE(v_seq_last, 0));
    PERFORM setval('alarm_id_seq', v_anchor, true);

    LOOP
        v_id := nextval('alarm_id_seq');
        EXIT WHEN v_id > v_floor;
    END LOOP;

    RETURN v_id;
END;
$$;

-- 补录提交时使用的同一把切换锁键，供应用层调用：
--   SELECT pg_advisory_xact_lock(881726354810293847);
