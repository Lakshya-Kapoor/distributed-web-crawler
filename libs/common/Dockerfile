# syntax=docker/dockerfile:1
# Test-only image for the shared library (build context: repository root).
FROM python:3.12.15-slim-bookworm AS test
ENV PYTHONDONTWRITEBYTECODE=1 PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1
WORKDIR /app
COPY libs/common /opt/libs/common
RUN pip install /opt/libs/common pytest==9.2.0 pytest-asyncio==1.5.0
COPY libs/common/tests ./tests
COPY libs/common/pytest.ini ./
RUN python -m pytest -q -p no:cacheprovider
