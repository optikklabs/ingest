package ingestionstats

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"log/slog"
	jitter "math/rand/v2"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/optikklabs/ingest/internal/infra/metrics"
	"github.com/optikklabs/ingest/internal/ingestion/core"
	"github.com/optikklabs/ingest/internal/ingestion/ingestionstats/schema"
)

type Signal string

const (
	SignalLogs    Signal = "logs"
	SignalSpans   Signal = "spans"
	SignalMetrics Signal = "metrics"
)

type Recorder interface{ Record([]*schema.StatRow) }

type statKey struct {
	tenant                       uint32
	hour                         int64
	signal, service, environment string
}

type HourlyRecorder struct {
	spool         string
	pending       []*schema.StatRow
	pub           core.Publisher[*schema.StatRow]
	flushInterval time.Duration
	mu            sync.Mutex
	rows          map[statKey]*schema.StatRow
	closing       bool
	done          chan struct{}
	closeOnce     sync.Once
	wg            sync.WaitGroup
}

const publishTimeout = 5 * time.Second

func NewHourlyRecorder(pub core.Publisher[*schema.StatRow], flushInterval time.Duration) *HourlyRecorder {
	spool := os.Getenv("OPTIKK_STATS_SPOOL")
	if spool == "" {
		spool = ".usage-spool"
	}
	r := &HourlyRecorder{spool: spool, pub: pub, flushInterval: flushInterval, rows: make(map[statKey]*schema.StatRow), done: make(chan struct{})}
	r.wg.Go(r.run)
	return r
}

func (r *HourlyRecorder) Record(rows []*schema.StatRow) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closing {
		return
	}
	for _, row := range rows {
		if row == nil {
			continue
		}
		k := statKey{row.GetTenantId(), row.GetBucketUnix(), row.GetSignal(), row.GetService(), row.GetEnvironment()}
		if cur := r.rows[k]; cur != nil {
			cur.RecordCount += row.GetRecordCount()
			cur.ByteCount += row.GetByteCount()
			continue
		}
		r.rows[k] = cloneRow(row)
	}
}

func cloneRow(row *schema.StatRow) *schema.StatRow {
	return &schema.StatRow{
		TenantId:    row.GetTenantId(),
		IncrementId: rand.Text(),
		BucketUnix:  row.GetBucketUnix(),
		Signal:      row.GetSignal(),
		Service:     row.GetService(),
		Environment: row.GetEnvironment(),
		RecordCount: row.GetRecordCount(),
		ByteCount:   row.GetByteCount(),
	}
}

func (r *HourlyRecorder) run() {
	// Jittered start so replicas never flush in lockstep: aligned flushes
	// produced identical insert blocks that ClickHouse's
	// replicated_deduplication_window silently dropped (prod incident).
	// Rows keep their hourly bucket; partial increments sum in the table.
	delay := time.Duration(jitter.Int64N(int64(r.flushInterval))) //nolint:gosec // G404: scheduling jitter, not a secret
	for {
		timer := time.NewTimer(delay)
		select {
		case <-r.done:
			timer.Stop()
			r.flush()
			if len(r.pending) > 0 {
				var records, bytes uint64
				for _, row := range r.pending {
					records += row.RecordCount
					bytes += row.ByteCount
				}
				slog.Error("usage not persisted on shutdown", slog.Uint64("records", records), slog.Uint64("bytes", bytes))
			}
			return
		case <-timer.C:
			r.flush()
			delay = r.flushInterval
		}
	}
}

// A failed or ambiguous acknowledgement replays exactly the same increments.
// ReplacingMergeTree and FINAL give retries one logical row per increment.
func (r *HourlyRecorder) flush() {
	// A failed persist leaves pending intact. Include the final live
	// snapshot before replaying any files, even if recovery coincides with close.
	r.mu.Lock()
	closing := r.closing
	if len(r.pending) == 0 || closing {
		for _, row := range r.rows {
			r.pending = append(r.pending, row)
		}
		clear(r.rows)
	}
	r.mu.Unlock()
	if err := os.MkdirAll(r.spool, 0o700); err != nil {
		r.failed(err)
		return
	}
	root, err := os.OpenRoot(r.spool)
	if err != nil {
		r.failed(err)
		return
	}
	defer func() { _ = root.Close() }()
	if len(r.pending) > 0 {
		if err := r.persist(root); err != nil {
			r.failed(err)
			return
		}
		r.pending = nil
	}
	entries, err := os.ReadDir(r.spool)
	if err != nil {
		r.failed(err)
		return
	}
	// Bound shutdown as a whole, but give each replay its own timeout during recovery.
	ctx := context.Background()
	var stop <-chan struct{} = r.done
	if closing {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, publishTimeout)
		defer cancel()
		stop = ctx.Done()
	}
	for _, entry := range entries {
		select {
		case <-stop:
			return
		default:
		}
		if !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		path := entry.Name()
		data, err := root.ReadFile(path)
		if err != nil {
			r.failed(err)
			continue
		}
		var rows []*schema.StatRow
		if err = json.Unmarshal(data, &rows); err != nil {
			r.failed(err)
			continue
		}
		pubCtx, cancel := context.WithTimeout(ctx, publishTimeout)
		err = r.pub.Publish(pubCtx, rows)
		cancel()
		if err != nil {
			r.failed(err)
			return
		}
		if err = root.Remove(path); err != nil {
			r.failed(err)
			return
		}
	}
}

func (r *HourlyRecorder) persist(root *os.Root) error {
	data, err := json.Marshal(r.pending)
	if err != nil {
		return err
	}
	dest := r.pending[0].IncrementId + ".json"
	tmp := dest + ".tmp"
	file, err := root.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err = file.Write(data); err == nil {
		err = file.Sync()
	}
	closeErr := file.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	return root.Rename(tmp, dest)
}

func (r *HourlyRecorder) failed(err error) {
	metrics.IngestionStatsFlushFailures.Inc()
	slog.Warn("ingestion_stats: flush failed, retaining increments for retry", slog.Any("error", err))
}

func (r *HourlyRecorder) Close() {
	r.closeOnce.Do(func() {
		r.mu.Lock()
		r.closing = true
		close(r.done)
		r.mu.Unlock()
		r.wg.Wait()
	})
}

func newRow(tenantID uint32, signal Signal, service, env string, records, bytes uint64) *schema.StatRow {
	return &schema.StatRow{TenantId: tenantID, BucketUnix: time.Now().UTC().Truncate(time.Hour).Unix(), Signal: string(signal), Service: service, Environment: env, RecordCount: records, ByteCount: bytes}
}
