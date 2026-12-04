"""gunicorn 配置：单 worker + 多线程。

单 worker 是刻意的：Web 控制台管理的“两条常驻连接”是进程内对象，
单进程保证 /api/online/slots 看到的就是页面背后那两条连接；
线程模式足以承载本工单的并发与自测流量。
"""
import os

bind = f"0.0.0.0:{os.environ.get('FLASK_RUN_PORT', '8000')}"
workers = int(os.environ.get("GUNICORN_WORKERS", "1"))
threads = int(os.environ.get("GUNICORN_THREADS", "16"))
worker_class = "gthread"
timeout = 60
graceful_timeout = 30
keepalive = 5
accesslog = "-"
errorlog = "-"
loglevel = os.environ.get("GUNICORN_LOG_LEVEL", "info")
