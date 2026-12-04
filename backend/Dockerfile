FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

# 先装依赖（利用层缓存）
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

# 应用代码与验收脚本
COPY app ./app
COPY scripts ./scripts
COPY gunicorn.conf.py ./gunicorn.conf.py

EXPOSE 8000

HEALTHCHECK --interval=10s --timeout=5s --start-period=25s --retries=12 \
    CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8000/api/health', timeout=4).status == 200 else 1)"

# 单 worker + 多线程：进程内恰好持有 slot-1/slot-2 两条常驻连接
CMD ["gunicorn", "-c", "gunicorn.conf.py", "app.main:app"]
