# syntax=docker/dockerfile:1
#
# Multi-stage build for the single Go engine binary (api / worker / migrate /
# healthcheck subcommands). Official pinned base images; runtime is minimal, runs as a
# non-root user, and contains only CA certificates + the static binary.

FROM golang:1.27-alpine AS build
WORKDIR /src

# Dependencies are cached separately from the source so code edits rebuild quickly.
COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/engine ./cmd/engine

FROM alpine:3.21
ARG VERSION=dev
ARG VCS_REF=unknown
LABEL org.opencontainers.image.title="webhook-engine" \
      org.opencontainers.image.description="Distributed webhook ingestion and payment retry engine" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${VCS_REF}" \
      org.opencontainers.image.source="https://github.com/Igboke/Distributed-Webhook-and-Payment-Retry-Engine"

RUN apk add --no-cache ca-certificates \
    && addgroup -S engine \
    && adduser -S -G engine -H -s /sbin/nologin engine

WORKDIR /app
COPY --from=build /out/engine /app/engine

USER engine
EXPOSE 8080 9091

# Healthchecks live in docker-compose per role: the API probes /ready while a worker has
# no HTTP API (adding one in the image would mark workers unhealthy).
# No ENTRYPOINT on purpose: docker-compose overrides `command` for the api (migrate &&
# api) and the worker (worker). The default command runs the API.
CMD ["/app/engine", "api"]
