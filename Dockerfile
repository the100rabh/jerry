# Build stage
# --platform=$BUILDPLATFORM runs the Go compiler natively on the build machine;
# TARGETOS/TARGETARCH (set automatically by BuildKit) make it emit an ARM
# binary, so cross-building for a Raspberry Pi needs no QEMU emulation.
FROM --platform=$BUILDPLATFORM golang:1.25-alpine AS builder
ARG TARGETOS
ARG TARGETARCH
WORKDIR /app
COPY go.mod go.sum* ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH go build -trimpath -ldflags="-w -s" -o /app/bin/monitor ./cmd/monitor

# Runtime stage
FROM alpine:3.22
WORKDIR /app
RUN apk add --no-cache ca-certificates tzdata \
    && addgroup -S -g 1000 app \
    && adduser -S -u 1000 -G app -h /app -s /sbin/nologin app \
    && mkdir -p /app/data /app/configs \
    && chown -R app:app /app

COPY --from=builder /app/bin/monitor /app/monitor

VOLUME ["/app/data", "/app/configs"]
USER app
ENTRYPOINT ["/app/monitor"]
