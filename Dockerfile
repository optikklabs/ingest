# ---------- Build Stage ----------
FROM --platform=$BUILDPLATFORM golang:1.26-alpine AS builder

WORKDIR /app

RUN apk add --no-cache git

COPY go.mod go.sum ./
RUN go mod download

COPY . .

ARG TARGETOS
ARG TARGETARCH
RUN CGO_ENABLED=0 GOOS=${TARGETOS:-linux} GOARCH=${TARGETARCH:-amd64} \
    go build -ldflags="-s -w" -o ingest ./cmd/ingest

# ---------- Runtime Stage ----------
FROM alpine:3.20

RUN apk --no-cache add ca-certificates

WORKDIR /app

COPY --from=builder /app/ingest .
COPY config.yml .

EXPOSE 18090 18317 18318

# Numeric so runAsNonRoot can verify the user (65534 = nobody).
RUN mkdir -p /app/.usage-spool && chown 65534:65534 /app/.usage-spool
USER 65534:65534

ENTRYPOINT ["./ingest"]


