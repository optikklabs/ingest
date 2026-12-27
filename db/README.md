# ClickHouse schema

Apply the numbered DDL to an empty ClickHouse instance with Keeper, macros and the storage policies from docker-compose.yml. Use a new Compose project and empty volumes when definitions change. Reapplying `IF NOT EXISTS` skips existing objects and cannot update their types, sorting keys or materialized views. Preserve any development data you need before rebuilding.

```sh
for f in db/*.sql; do clickhouse-client -mn < "$f"; done
```

On the live cluster add `-n optikk` where the client is not already scoped to
the database.

## Files

| File | Objects |
|---|---|
| `00_database.sql` | `optikk` database |
| `01_spans.sql` | `spans` — raw trace spans |
| `02_logs.sql` | `logs` |
| `03_metrics.sql` | `metrics` — raw datapoints with promoted series dimensions |
| `04_metrics_series.sql` | `metrics_series` — metadata keyed by metric fingerprint |
| `05_metrics_rollups.sql` | `metrics_1m_v2/5m_v2/1h_v2` and their materialized views |
| `06_llm_rollups.sql` | `llm_stats_1m` and `spans_to_llm_stats_1m` |
| `07_ingestion_stats.sql` | `ingestion_stats` |
| `08_spans_root.sql` | `spans_root` and `spans_to_root` |
| `09_llm_scores.sql` | `llm_scores` |
| `10_span_rollups.sql` | `span_stats_1m/5m/1h` and their materialized views |
| `11_log_rollups.sql` | `logs_stats_1m` and `logs_to_stats_1m` |
| `12_error_events.sql` | `error_events` and `spans_to_error_events` |
| `13_llm_spans.sql` | `llm_spans` and `spans_to_llm_spans` — narrow GenAI span index |

`span_stats` is the single source for span-derived reads: RED, per-host/pod
aggregates, database and Kafka RED, and the service-graph edges. There is no
separate edge table — edges are the client-side rows
(`kind_string IN ('CLIENT','PRODUCER')`, non-empty `peer_name`).

## Accounting and metric retention

Mount a writable persistent directory per ingest replica at `/app/.usage-spool` or set `OPTIKK_STATS_SPOOL`. Each flush stages usage increments before publishing. Restarting with the same directory replays unacknowledged batches. Monitor disk space and flush failures. The in-memory interval before a flush is still vulnerable to abrupt process loss.

Raw metrics retain 32 days, moving to the main volume after three days. This covers the 31-day usage range plus counter lookback. Budget disk capacity for raw series before deployment. Scope name, version, schema URL and attributes use the reserved `otel.scope.` prefix.
