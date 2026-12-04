"""运行配置：全部可通过环境变量覆盖（Docker Compose 已注入 DATABASE_URL）。"""
import os


def _env(name: str, default: str) -> str:
    value = os.environ.get(name)
    return value if value not in (None, "") else default


# 标准 libpq DSN，例如 postgresql://alarm:alarmpass@db:5432/alarmdb
DATABASE_URL = _env(
    "DATABASE_URL",
    "postgresql://alarm:alarmpass@127.0.0.1:5432/alarmdb",
)

HOST = _env("FLASK_RUN_HOST", "0.0.0.0")
PORT = int(_env("FLASK_RUN_PORT", "8000"))

# 补录切换咨询锁键（必须与 schema.sql 中 alarm_next_id() 内常量一致）
SEQ_SWITCH_LOCK_KEY = 881726354810293847

# 启动时建表/执行 schema 的重试次数与间隔
SCHEMA_RETRIES = int(_env("SCHEMA_RETRIES", "30"))
SCHEMA_RETRY_INTERVAL = float(_env("SCHEMA_RETRY_INTERVAL", "1"))

SEVERITIES = ("critical", "warning", "info", "debug")
