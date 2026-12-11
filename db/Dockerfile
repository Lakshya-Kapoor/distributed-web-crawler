# syntax=docker/dockerfile:1
FROM python:3.12.15-slim-bookworm
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1
RUN pip install asyncpg==0.32.0 && useradd -r -u 10001 app
WORKDIR /app
COPY db/migrate.py ./
COPY db/migrations ./migrations
ARG VERSION=dev
ENV APP_VERSION=$VERSION
USER 10001
CMD ["python", "migrate.py"]
