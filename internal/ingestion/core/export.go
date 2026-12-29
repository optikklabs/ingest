package core

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/optikklabs/ingest/internal/infra/auth"
	"github.com/optikklabs/ingest/internal/infra/metrics"
)

// Budget the serialized payloads in mapping and publication across all signals.
// One tenant can occupy four maximum-sized requests without consuming the pool.
const tenantBytes = 64 << 20
const globalBytes = 256 << 20

type byteBudget struct {
	mu     sync.Mutex
	total  int
	active map[int64]int
}

var inflight = byteBudget{active: make(map[int64]int)}

func (b *byteBudget) reserve(id int64, n int) string {
	b.mu.Lock()
	defer b.mu.Unlock()
	if n > tenantBytes-b.active[id] {
		return "tenant"
	}
	if n > globalBytes-b.total {
		return "global"
	}
	b.active[id] += n
	b.total += n
	return ""
}

func (b *byteBudget) release(id int64, n int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.active[id] -= n
	b.total -= n
	if b.active[id] == 0 {
		delete(b.active, id)
	}
}

// ExportOTLP is the shared body of the spans/logs/metrics OTLP handlers:
// resolve the tenant from context, map the request into rows (timed), and
// publish them (timed), converting failures into gRPC status errors.
//
// It returns the mapped rows, the mapper's usage tally and the tenant so
// callers can emit ingestion stats and signal-specific side effects after a
// successful publish. Usage is opaque (U) so core stays independent of the
// ingestionstats package, which itself depends on core.
func ExportOTLP[T Row, U any](
	ctx context.Context,
	signal string, size int,
	mapRows func(tenantID int64) ([]T, U, error),
	publish func(ctx context.Context, rows []T) error,
) (rows []T, usage U, tenantID int64, err error) {
	tenantID, ok := auth.TenantIDFromContext(ctx)
	if !ok {
		return nil, usage, 0, status.Error(codes.Unauthenticated, "tenant id missing from context")
	}

	if reason := inflight.reserve(tenantID, size); reason != "" {
		metrics.ExportRejected.WithLabelValues(signal, reason).Inc()
		slog.DebugContext(ctx, "export over byte budget", slog.Int64("tenant_id", tenantID), slog.String("reason", reason))
		return nil, usage, tenantID, status.Error(codes.ResourceExhausted, "too many bytes in flight")
	}
	defer inflight.release(tenantID, size)
	mapStart := time.Now()
	rows, usage, err = mapRows(tenantID)
	metrics.MapperDuration.WithLabelValues(signal).Observe(time.Since(mapStart).Seconds())
	if err != nil {
		return nil, usage, tenantID, status.Error(codes.InvalidArgument, err.Error())
	}
	metrics.MapperRowsPerRequest.WithLabelValues(signal).Observe(float64(len(rows)))
	if len(rows) == 0 {
		return rows, usage, tenantID, nil
	}

	pubStart := time.Now()
	if err := publish(ctx, rows); err != nil {
		metrics.HandlerPublishDuration.WithLabelValues(signal, "err").Observe(time.Since(pubStart).Seconds())
		slog.ErrorContext(ctx, signal+" handler: publish failed", slog.Any("error", err))
		return nil, usage, tenantID, status.Error(codes.Unavailable, "telemetry pipeline unavailable")
	}
	metrics.HandlerPublishDuration.WithLabelValues(signal, "ok").Observe(time.Since(pubStart).Seconds())
	return rows, usage, tenantID, nil
}
