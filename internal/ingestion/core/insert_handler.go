package core

import (
	"context"
	"fmt"
	"hash/fnv"
	"io"
	"log/slog"
	"runtime/debug"
	"slices"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	kafkainfra "github.com/optikklabs/ingest/internal/infra/kafka"
	"github.com/optikklabs/ingest/internal/infra/metrics"
)

const insertTimeout = 30 * time.Second

// dedupToken derives a deterministic insert_deduplication_token from the
// batch's sorted (partition, offset-range) spans, so ClickHouse drops the
// block when Kafka redelivers the same record set after a crash before
// commit. Redelivery with different batch boundaries still duplicates —
// accepted, matching the platform's accepted-loss semantics.
func dedupToken(signal string, recs []*kgo.Record) string {
	type offsetSpan struct{ min, max int64 }
	byPartition := make(map[int32]*offsetSpan)
	for _, rec := range recs {
		s, ok := byPartition[rec.Partition]
		if !ok {
			byPartition[rec.Partition] = &offsetSpan{min: rec.Offset, max: rec.Offset}
			continue
		}
		s.min = min(s.min, rec.Offset)
		s.max = max(s.max, rec.Offset)
	}
	partitions := make([]int32, 0, len(byPartition))
	for p := range byPartition {
		partitions = append(partitions, p)
	}
	slices.Sort(partitions)

	h := fnv.New64a()
	_, _ = io.WriteString(h, signal)
	for _, p := range partitions {
		s := byPartition[p]
		_, _ = fmt.Fprintf(h, "|%d:%d-%d", p, s.min, s.max)
	}
	return fmt.Sprintf("%016x", h.Sum64())
}

func NewInsertHandler[T Row](signal string, writer Writer[T], dlq *DLQ, newRow func() T) kafkainfra.RecordHandler {
	return func(ctx context.Context, recs []*kgo.Record) (outcome kafkainfra.BatchOutcome) {
		valid := recs
		malformed := 0

		// Derive from WithoutCancel so an already-fetched batch finishes
		// inserting or parking in the DLQ during graceful shutdown.
		workCtx := context.WithoutCancel(ctx)
		// A mapper panic parks the valid prefix and the unprocessed suffix.
		defer func() {
			if p := recover(); p != nil {
				slog.ErrorContext(workCtx, "ingest consumer: handler panic → DLQ",
					slog.String("signal", signal),
					slog.Int("records", len(recs)),
					slog.Any("panic", p),
					slog.String("stack", string(debug.Stack())),
				)
				dlqCtx, cancel := context.WithTimeout(workCtx, insertTimeout)
				outcome = dlq.PublishAll(dlqCtx, append(valid, recs[len(valid)+malformed:]...), DLQReasonPanic, fmt.Errorf("worker panic: %v", p))
				cancel()
			}
			outcome.Malformed = malformed
		}()
		rows := make([]T, 0, len(recs))

		for idx, rec := range recs {
			row := newRow()
			if err := proto.Unmarshal(rec.Value, row); err != nil {
				if malformed == 0 {
					// Only copy when filtering. Appending must never overwrite the commit batch.
					valid = slices.Clip(recs[:idx])
				}
				malformed++
				metrics.MalformedRecords.WithLabelValues(signal).Inc()
				slog.WarnContext(workCtx, "ingest consumer: dropped malformed record",
					slog.String("signal", signal),
					slog.Int("partition", int(rec.Partition)),
					slog.Int64("offset", rec.Offset),
					slog.Any("error", err),
				)
				continue
			}
			rows = append(rows, row)
			if malformed > 0 {
				valid = append(valid, rec)
			}
		}
		if len(rows) == 0 {
			return outcome
		}
		// A hung ClickHouse connection must not wedge the worker (and, via
		// in-order commits, every batch behind it). On expiry the batch is
		// DLQ'd like any other insert failure — a deadline, not a retry.
		insertCtx, cancel := context.WithTimeout(workCtx, insertTimeout)
		defer cancel()
		insertCtx = clickhouse.Context(insertCtx, clickhouse.WithSettings(clickhouse.Settings{
			"insert_deduplication_token": dedupToken(signal, valid),
		}))
		if err := writer.Insert(insertCtx, rows); err != nil {
			slog.ErrorContext(workCtx, "ingest consumer: ClickHouse insert failed → DLQ",
				slog.String("signal", signal),
				slog.Int("rows", len(rows)),
				slog.Any("error", err),
			)
			dlqCtx, dlqCancel := context.WithTimeout(workCtx, insertTimeout)
			outcome = dlq.PublishAll(dlqCtx, valid, DLQReasonInsertFailure, err)
			dlqCancel()
		} else {
			outcome.Inserted = len(rows)
		}
		return outcome
	}
}
