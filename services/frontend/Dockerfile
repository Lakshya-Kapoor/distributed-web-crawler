# syntax=docker/dockerfile:1
# Build context: repository root.  Targets: test (typecheck + unit tests), runtime (default).
FROM node:22.24.0-alpine3.24 AS deps
WORKDIR /app
COPY services/frontend/package.json services/frontend/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY services/frontend/ ./

FROM deps AS test
RUN npm run typecheck && npm test

FROM deps AS build
ARG VERSION=dev
ENV VITE_APP_VERSION=$VERSION
RUN npm run build

FROM nginx:1.30.9-alpine AS runtime
ARG VERSION=dev
LABEL org.opencontainers.image.source="https://github.com/Lakshya-Kapoor/distributed-web-crawler" \
      org.opencontainers.image.version="$VERSION"
COPY services/frontend/nginx-main.conf /etc/nginx/nginx.conf
COPY services/frontend/nginx.conf /etc/nginx/conf.d/default.conf
COPY --from=build /app/dist /usr/share/nginx/html
RUN echo "{\"version\":\"$VERSION\"}" > /usr/share/nginx/html/version.json \
    && chown -R nginx:nginx /usr/share/nginx/html
USER nginx
EXPOSE 8080
