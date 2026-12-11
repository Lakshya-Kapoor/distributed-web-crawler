# syntax=docker/dockerfile:1
# Build context: repository root.  Targets: test (runs unit tests), runtime (default).
FROM python:3.12.15-slim-bookworm AS base
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1
RUN useradd --system --uid 10001 --no-create-home app
WORKDIR /app
COPY libs/common /opt/libs/common
COPY services/testsite/requirements.txt ./
RUN pip install /opt/libs/common -r requirements.txt
COPY services/testsite/crawler_testsite ./crawler_testsite

FROM base AS test
COPY services/testsite/requirements-dev.txt services/testsite/pytest.ini ./
RUN pip install -r requirements-dev.txt
COPY services/testsite/tests ./tests
RUN POSTGRES_PASSWORD=unit-test python -m pytest -q -p no:cacheprovider

FROM base AS runtime
ARG VERSION=dev
ENV APP_VERSION=$VERSION
LABEL org.opencontainers.image.source="https://github.com/Lakshya-Kapoor/distributed-web-crawler" \
      org.opencontainers.image.version="$VERSION"
USER 10001
EXPOSE 8000
CMD ["python", "-m", "crawler_testsite"]
