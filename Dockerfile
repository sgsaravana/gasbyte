# syntax=docker/dockerfile:1
ARG GASBYTE_VERSION=1.0.0-beta.36

FROM oven/bun:1.4.5 AS build
ARG GASBYTE_VERSION
ENV GASBYTE_VERSION=${GASBYTE_VERSION}
WORKDIR /app
COPY package.json bun.lock ./
RUN bun install --frozen-lockfile
COPY tsconfig.json ./
COPY src ./src
COPY web ./web
RUN bun run web:build

FROM oven/bun:1.4.5-slim AS runtime
ARG GASBYTE_VERSION
LABEL org.opencontainers.image.version="${GASBYTE_VERSION}"
ENV GASBYTE_VERSION="${GASBYTE_VERSION}"
WORKDIR /app
ENV NODE_ENV=production
COPY package.json bun.lock ./
RUN bun install --frozen-lockfile --production
COPY src ./src
COPY --from=build /app/web/dist ./web/dist
RUN mkdir -p /app/data && chown -R bun:bun /app
USER bun
EXPOSE 3000
CMD ["bun", "run", "src/api/main.ts"]
