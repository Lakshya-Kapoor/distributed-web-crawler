# syntax=docker/dockerfile:1
# Integration-test runner (build context: repository root).
FROM python:3.12.15-slim-bookworm
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1
WORKDIR /app
COPY libs/common /opt/libs/common
RUN pip install /opt/libs/common httpx==0.29.0 pytest==9.2.0 pytest-asyncio==1.5.0
COPY db/migrations ./migrations
COPY tests/integration ./
CMD ["python", "-m", "pytest", "-v", "-p", "no:cacheprovider", "--junitxml=/reports/integration.xml"]
