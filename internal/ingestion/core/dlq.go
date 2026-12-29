package core

import (
	"context"
	"errors"
	"log/slog"
	"strconv"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	kafkainfra "github.com/optikklabs/ingest/internal/infra/kafka"
	"github.com/optikklabs/ingest/internal/infra/metrics"
)

type batchPublisher interface {
	PublishBatch(context.Context, []*kgo.Record) kgo.ProduceResults
}

type DLQ struct {
	base   batchPublisher
	topic  string
	signal string
}

func NewDLQ(base batchPublisher, topic, signal string) *DLQ {
	return &DLQ{base: base, topic: topic, signal: signal}
}

// Low-cardinality reason classes for the dlq_records_total metric; the full
// error text travels in the x-dlq-reason record header instead.
const (
	DLQReasonInsertFailure = "insert_failure"
	DLQReasonPanic         = "panic"
)

func (d *DLQ) PublishAll(ctx context.Context, recs []*kgo.Record, reasonClass string, reason error) (outcome kafkainfra.BatchOutcome) {
	if d == nil || len(recs) == 0 {
		outcome.Rejected = len(recs)
		return outcome
	}
	reasonStr := ""
	if reason != nil {
		reasonStr = reason.Error()
	}
	out := make([]*kgo.Record, 0, len(recs))
	for _, r := range recs {
		out = append(out, &kgo.Record{
			Topic: d.topic,
			Key:   r.Key,
			Value: r.Value,
			Headers: []kgo.RecordHeader{
				{Key: "x-source-topic", Value: []byte(r.Topic)},
				{Key: "x-source-partition", Value: strconv.AppendInt(nil, int64(r.Partition), 10)},
				{Key: "x-source-offset", Value: strconv.AppendInt(nil, r.Offset, 10)},
				{Key: "x-dlq-reason", Value: []byte(reasonStr)},
				{Key: "x-dlq-signal", Value: []byte(d.signal)},
			},
		})
	}
	results := d.base.PublishBatch(ctx, out)
	for _, res := range results {
		switch {
		case res.Err == nil:
			outcome.Parked++
		case errors.Is(res.Err, kerr.MessageTooLarge), errors.Is(res.Err, kerr.InvalidRecord),
			errors.Is(res.Err, kerr.TopicAuthorizationFailed), errors.Is(res.Err, kerr.InvalidTopicException),
			errors.Is(res.Err, kgo.ErrMaxBuffered):
			outcome.Rejected++
		default:
			// A timeout or transport failure can occur after the broker wrote the record.
			outcome.Unconfirmed++
		}
	}
	metrics.DLQRecordsTotal.WithLabelValues(d.signal, reasonClass).Add(float64(outcome.Parked))
	metrics.RecordsLost.WithLabelValues(d.signal).Add(float64(outcome.Rejected))
	metrics.DLQUnconfirmed.WithLabelValues(d.signal).Add(float64(outcome.Unconfirmed))
	if err := results.FirstErr(); err != nil {
		slog.ErrorContext(ctx, "DLQ publish incomplete", slog.String("topic", d.topic), slog.Any("error", err))
	}
	return outcome
}
