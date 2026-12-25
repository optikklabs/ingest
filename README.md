# optikk ingest

The ingestion layer of the Optikk observability backend. Accepts OTLP (gRPC +
HTTP), processes telemetry through Kafka, and writes spans, logs, and metrics to
**ClickHouse**. Owns the ClickHouse schema.

## Layout

```text
ingest/
├── cmd/ingest/            # Entrypoint: config, logger, signals, app.New(cfg).Start(ctx)
├── internal/
│   ├── app/               # Wiring, manifest (manifest.go), transports, lifecycle
│   ├── config/            # YAML/env config structs
│   ├── ingestion/
│   │   ├── core/          # Shared produce -> consume -> batch insert + DLQ runtime
│   │   └── <signal>/      # spans, logs, metrics, metricseries, llmscores, ingestionstats
│   ├── infra/             # External clients & transports (auth, authrepo, database, kafka, metrics, otlphttp)
│   └── shared/            # Pure helpers (fingerprint, otlp, timebucket)
└── db/                    # ClickHouse DDL (numbered SQL, see db/README.md) + config.d/
```

## Schema

The ClickHouse DDL lives in [`db`](db) as numbered `.sql` files and is
**applied by hand** — the service does not migrate on boot. Apply it (in lexical
order) at least once before starting `ingest` or `query` against a fresh
cluster, or they will fail against missing tables. The DDL is idempotent
(`CREATE ... IF NOT EXISTS`), so re-applying is safe.

Local (ClickHouse on `localhost`):

```bash
for f in db/*.sql; do clickhouse-client -mn < "$f"; done
```

In-cluster (e.g. AKS):

```bash
for f in db/*.sql; do
  kubectl -n optikk exec -i chi-optikk-cluster-0-0-0 -c clickhouse -- \
    clickhouse-client -mn < "$f"
done
```

Because schema is now hand-rolled, the old `schema_migrations` tracking table is
an inert leftover on existing clusters — harmless, drop it whenever.

## Local Development

```bash
docker compose up -d   # ClickHouse + MariaDB + Kafka
make run               # health/metrics :18090, OTLP gRPC :18317, HTTP :18318
```

Configuration is read from `config.yml` (env overrides via the `OPTIKK_` prefix).

## Commands

- `make build` — compile binary to `bin/ingest`
- `make run` — run `./cmd/ingest`
- `make proto` — regenerate row `*.pb.go` files
- `make fmt` — format with `golangci-lint fmt`
- `make vet` — `go vet ./...`
- `make lint` — `golangci-lint run ./...`
- `make test` — `go test -race ./...`
- `make vulncheck` — run `govulncheck ./...`

## Related Repos

- Query API: [`../query/README.md`](../query/README.md)
- Frontend: [`../web/README.md`](../web/README.md)
