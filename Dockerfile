# Multi-stage build. modernc.org/sqlite is pure Go (no CGO), so
# CGO_ENABLED=0 works and the final image needs no C toolchain / libsqlite3
# at all — the whole reason that driver was chosen over mattn/go-sqlite3.

FROM golang:1.25-alpine AS builder
WORKDIR /build

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux GOARCH=$(go env GOARCH) \
    go build -ldflags="-w -s" -o /build/api ./cmd/api

FROM alpine:latest
RUN apk --no-cache add ca-certificates tzdata wget && \
    addgroup -g 1000 appuser && \
    adduser -D -u 1000 -G appuser appuser

WORKDIR /app
COPY --from=builder /build/api ./api

RUN mkdir -p /app/data && chown -R appuser:appuser /app
USER appuser

ENV DB_PATH=/app/data/library.db
EXPOSE 8080

HEALTHCHECK --interval=15s --timeout=5s --start-period=5s --retries=5 \
    CMD wget --quiet --tries=1 --spider http://localhost:8080/health || exit 1

CMD ["./api"]
