FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    DATA_DIR=/app/data

WORKDIR /app

# sqlite3 is included for consistent online backups (`VACUUM INTO`).
RUN apt-get update \
    && apt-get install -y --no-install-recommends sqlite3 \
    && rm -rf /var/lib/apt/lists/*

COPY requirements-prod.lock.txt ./
RUN pip install --no-cache-dir --require-hashes -r requirements-prod.lock.txt

COPY pyproject.toml ./
COPY papra_suite ./papra_suite
RUN pip install --no-cache-dir --no-deps .

RUN groupadd --gid 1000 papra \
    && useradd --uid 1000 --gid 1000 --create-home --shell /usr/sbin/nologin papra \
    && mkdir -p /app/data \
    && chown -R 1000:1000 /app/data

USER 1000:1000

VOLUME ["/app/data"]

HEALTHCHECK --interval=30s --timeout=5s --start-period=15s --retries=3 \
    CMD ["python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8080/healthz', timeout=3).read()"]

CMD ["papra-suite", "serve"]
