# syntax=docker/dockerfile:1
#
# Multi-stage build for the single Go engine binary (api / worker / migrate /
# healthcheck subcommands). The runtime image is minimal and runs as a non-root user.

FROM golang:1.26-alpine AS build
WORKDIR /src

# Dependencies are cached separately from the source so code edits rebuild quickly.
COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/engine ./cmd/engine

FROM alpine:3.21
RUN apk add --no-cache ca-certificates \
    && addgroup -S engine \
    && adduser -S -G engine -H -s /sbin/nologin engine

WORKDIR /app
COPY --from=build /out/engine /app/engine

USER engine
EXPOSE 8080

# No ENTRYPOINT on purpose: docker-compose overrides `command` for the api (migrate &&
# api) and the worker (worker). The default command runs the API.
CMD ["/app/engine", "api"]
