package metrics

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/protobuf/proto"

	metricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"

	"github.com/optikklabs/ingest/internal/ingestion/core"
	"github.com/optikklabs/ingest/internal/ingestion/ingestionstats"
	"github.com/optikklabs/ingest/internal/ingestion/metrics/schema"
	"github.com/optikklabs/ingest/internal/ingestion/metricseries"
	seriesschema "github.com/optikklabs/ingest/internal/ingestion/metricseries/schema"
)

type Handler struct {
	metricspb.UnimplementedMetricsServiceServer
	metricsPublisher core.Publisher[*schema.Row]
	seriesPublisher  core.Publisher[*seriesschema.SeriesRow]
	seriesDedup      *metricseries.Dedup
	stats            ingestionstats.Recorder
}

func NewHandler(mp core.Publisher[*schema.Row], sp core.Publisher[*seriesschema.SeriesRow], dedup *metricseries.Dedup, stats ingestionstats.Recorder) *Handler {
	return &Handler{
		metricsPublisher: mp,
		seriesPublisher:  sp,
		seriesDedup:      dedup,
		stats:            stats,
	}
}

func (h *Handler) Export(ctx context.Context, req *metricspb.ExportMetricsServiceRequest) (*metricspb.ExportMetricsServiceResponse, error) {
	var seriesRows []*seriesschema.SeriesRow
	size := proto.Size(req)
	_, usage, tenantID, err := core.ExportOTLP(ctx, "metrics", size,
		func(tenantID int64) ([]*schema.Row, []ingestionstats.ResourceUsage, error) {
			rows, series, usage, mapErr := mapRequest(tenantID, req)
			if mapErr != nil {
				return nil, nil, mapErr
			}
			seriesRows = series
			return rows, usage, nil
		},
		func(ctx context.Context, rows []*schema.Row) error { return h.publishPair(ctx, rows, seriesRows) },
	)
	if err != nil {
		return nil, err
	}
	ingestionstats.EmitUsage(h.stats, tenantID, ingestionstats.SignalMetrics, usage, size)
	return &metricspb.ExportMetricsServiceResponse{}, nil
}

// publishPair publishes metric rows together with their dedup-filtered series
// metadata, marking series only after the synchronous publish succeeded so a
// failed publish keeps them eligible for republish on the next export.
func (h *Handler) publishPair(ctx context.Context, rows []*schema.Row, seriesRows []*seriesschema.SeriesRow) error {
	bucket := h.seriesDedup.Bucket(time.Now())
	unpublished := h.seriesDedup.FilterUnpublished(seriesRows, bucket)
	// Metadata is replaceable. Never publish samples before its acknowledgement:
	// a metadata failure must not make the exporter retry accepted samples.
	if err := h.seriesPublisher.Publish(ctx, unpublished); err != nil {
		return fmt.Errorf("metric series publish: %w", err)
	}
	h.seriesDedup.MarkPublished(unpublished, bucket)
	return h.metricsPublisher.Publish(ctx, rows)
}
