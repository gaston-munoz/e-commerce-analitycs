FROM python:3.12-slim

WORKDIR /app

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PYTHONPATH=/app/src

COPY pyproject.toml ./

# Install runtime deps only (no `-e`, no dev extras).
RUN pip install --no-cache-dir \
    "fastapi==0.115.0" \
    "uvicorn[standard]==0.30.6" \
    "pydantic==2.9.2" \
    "pydantic-settings==2.5.2" \
    "asyncpg==0.29.0" \
    "aio-pika==9.4.3" \
    "python-dateutil==2.9.0.post0"

COPY src ./src

# CMD is overridden per service in docker-compose.yml.
CMD ["python", "-m", "ingestion.main"]
