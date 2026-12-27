# ingest

OTLP (gRPC + HTTP) ingestion service for Optikk. Streams telemetry through Kafka into ClickHouse.

## Run

```bash
docker compose up -d
for f in db/*.sql; do clickhouse-client -mn < "$f"; done
make run   # health :18090 · OTLP gRPC :18317 · HTTP :18318
```

Config: `config.yml` (env overrides with `OPTIKK_`). Schema in [`db/`](db) is idempotent and applied manually.

## Commands

- `make build` · `make run` · `make test` · `make vet` · `make lint`
