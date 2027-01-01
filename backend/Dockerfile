FROM python:3.11-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    DATA_DIR=/app/data \
    CHRONOGRAPH_STORAGE_DIR=/app/state

COPY backend/requirements.txt .
RUN pip install --no-cache-dir --default-timeout=120 --retries 10 --upgrade pip "setuptools>=78.1.1" \
    && pip install --no-cache-dir --default-timeout=120 --retries 10 -r requirements.txt

COPY backend/app ./app
COPY backend/alembic.ini ./alembic.ini
COPY backend/alembic ./alembic
COPY data ./data
COPY backend/docker-entrypoint.sh /app/docker-entrypoint.sh
RUN groupadd --system chronograph \
    && useradd --system --gid chronograph --home-dir /app --shell /usr/sbin/nologin chronograph \
    && sed -i 's/\r$//' /app/docker-entrypoint.sh \
    && chmod +x /app/docker-entrypoint.sh \
    && mkdir -p /app/state \
    && chown -R chronograph:chronograph /app \
    && chmod 1777 /app/state

USER chronograph

EXPOSE 8000

HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8000/api/live', timeout=3)" || exit 1

ENTRYPOINT ["/app/docker-entrypoint.sh"]
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000", "--timeout-graceful-shutdown", "15"]
