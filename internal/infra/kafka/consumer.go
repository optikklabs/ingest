package kafka

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/optikklabs/ingest/internal/infra/metrics"
)

const commitTimeout = 10 * time.Second

type Consumer struct {
	client         *kgo.Client
	maxPollRecords int
	workers        int
	signal         string
}

func NewConsumer(client *kgo.Client, maxPollRecords, workers int, signal string) *Consumer {
	return &Consumer{client: client, maxPollRecords: maxPollRecords, workers: workers, signal: signal}
}

// RecordHandler processes a batch; it owns panic recovery and DLQ handling.
type RecordHandler func(ctx context.Context, recs []*kgo.Record) BatchOutcome

type BatchOutcome struct {
	Inserted, Malformed, Parked, Rejected, Unconfirmed int
}

type batchJob struct {
	recs []*kgo.Record
	done chan time.Time
}

func (c *Consumer) Run(ctx context.Context, handle RecordHandler) {
	workerChan := make(chan batchJob, c.workers*2)
	committerChan := make(chan batchJob, c.workers*2)

	var wg sync.WaitGroup

	for range c.workers {
		wg.Go(func() {
			c.workerLoop(ctx, workerChan, handle)
		})
	}

	wg.Go(func() {
		c.committerLoop(ctx, committerChan)
	})

	c.fetchLoop(ctx, workerChan, committerChan)

	close(workerChan)
	close(committerChan)
	wg.Wait()
}

func (c *Consumer) fetchLoop(ctx context.Context, workerChan chan<- batchJob, committerChan chan<- batchJob) {
	for {
		fetches := c.client.PollRecords(ctx, c.maxPollRecords)
		if fetches.IsClientClosed() || ctx.Err() != nil {
			return
		}

		fetches.EachError(func(t string, p int32, err error) {
			metrics.ConsumerFetchErrors.WithLabelValues(c.signal).Inc()
			slog.WarnContext(ctx, "kafka fetch error", slog.String("topic", t), slog.Int("partition", int(p)), slog.Any("error", err))
		})

		recs := fetches.Records()
		if len(recs) == 0 {
			continue
		}

		job := batchJob{
			recs: recs,
			done: make(chan time.Time, 1),
		}

		select {
		case workerChan <- job:
		case <-ctx.Done():
			return
		}
		metrics.ConsumerInflightBatches.WithLabelValues(c.signal).Inc()

		// Once admitted, drain the job and its commit even on shutdown.
		committerChan <- job
	}
}

func (c *Consumer) workerLoop(ctx context.Context, in <-chan batchJob, handle RecordHandler) {
	for job := range in {
		start := time.Now()
		out := handle(ctx, job.recs)
		if out.Rejected+out.Unconfirmed > 0 {
			slog.ErrorContext(ctx, "ingest: advancing offsets with unparked records", slog.String("signal", c.signal), slog.Any("outcomes", out))
		}
		metrics.ConsumerBatchInsertDuration.WithLabelValues(c.signal).Observe(time.Since(start).Seconds())
		job.done <- time.Now()
	}
}

// Commit in fetch order, including after measured loss, to keep fresh traffic moving.
func (c *Consumer) committerLoop(ctx context.Context, in <-chan batchJob) {
	for job := range in {
		finished := <-job.done
		metrics.CommitDuration.WithLabelValues(c.signal, "wait").Observe(time.Since(finished).Seconds())
		start := time.Now()
		commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), commitTimeout)
		if err := c.client.CommitRecords(commitCtx, job.recs...); err != nil {
			metrics.CommitErrors.WithLabelValues(c.signal).Inc()
			slog.ErrorContext(commitCtx, "kafka commit error", slog.Any("error", err))
		}
		cancel()
		metrics.CommitDuration.WithLabelValues(c.signal, "commit").Observe(time.Since(start).Seconds())
		metrics.ConsumerInflightBatches.WithLabelValues(c.signal).Dec()
	}
}
