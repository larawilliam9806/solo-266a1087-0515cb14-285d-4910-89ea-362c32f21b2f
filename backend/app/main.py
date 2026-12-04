"""Flask 应用工厂与入口。

* 本地运行：  python -m app.main
* Docker/gunicorn：gunicorn app.main:app（见 gunicorn.conf.py / Dockerfile）
"""
from __future__ import annotations

import logging

from flask import Flask

from . import config
from .db import ensure_schema
from .routes import bp
from .slots import manager

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
logger = logging.getLogger("alarm-backfill")


def create_app(run_schema: bool = True) -> Flask:
    app = Flask(__name__)
    app.config["JSON_AS_ASCII"] = False  # Flask 3 中由 provider 控制，下面再设置

    if run_schema:
        ensure_schema()
        logger.info("schema 已就绪")

    app.register_blueprint(bp)

    # Flask 3：让 JSON 响应直接输出中文、不转义
    try:
        app.json.ensure_ascii = False
    except Exception:  # noqa: BLE001
        pass

    @app.get("/api")
    def api_index():
        return {
            "service": "alarm-backfill",
            "endpoints": [
                "GET /api/health",
                "GET /api/sequence",
                "GET /api/alarms?limit=&source=",
                "GET /api/alarms/<id>",
                "POST /api/batches",
                "GET /api/batches",
                "GET /api/batches/<uuid>",
                "POST /api/batches/<uuid>/check",
                "POST /api/batches/<uuid>/commit",
                "GET /api/online/slots",
                "POST /api/online/slots/1|2/write",
                "POST /api/online/slots/1|2/next",
                "POST /api/online/slots/1|2/reconnect",
            ],
        }

    # 预热两条常驻连接（失败不阻断启动，页面会显示未连接并可重试）
    manager.ensure_started()
    return app


# gunicorn 目标：app.main:app
app = create_app()


if __name__ == "__main__":
    logger.info("启动 Flask: %s:%s", config.HOST, config.PORT)
    app.run(host=config.HOST, port=config.PORT, threaded=True, use_reloader=False)
