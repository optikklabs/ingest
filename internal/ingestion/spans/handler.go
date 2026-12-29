package spans

import (
	"context"

	"google.golang.org/protobuf/proto"

	tracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"

	"github.com/optikklabs/ingest/internal/ingestion/core"
	"github.com/optikklabs/ingest/internal/ingestion/ingestionstats"
	"github.com/optikklabs/ingest/internal/ingestion/llmscores"
	llmscoresschema "github.com/optikklabs/ingest/internal/ingestion/llmscores/schema"
	"github.com/optikklabs/ingest/internal/ingestion/spans/schema"
)

type Handler struct {
	tracepb.UnimplementedTraceServiceServer
	producer        core.Publisher[*schema.Row]
	scoresPublisher *core.AsyncPublisher[*llmscoresschema.ScoreRow]
	stats           ingestionstats.Recorder
}

func NewHandler(p core.Publisher[*schema.Row], sp *core.AsyncPublisher[*llmscoresschema.ScoreRow], stats ingestionstats.Recorder) *Handler {
	return &Handler{
		producer:        p,
		scoresPublisher: sp,
		stats:           stats,
	}
}

func (h *Handler) Export(ctx context.Context, req *tracepb.ExportTraceServiceRequest) (*tracepb.ExportTraceServiceResponse, error) {
	size := proto.Size(req)
	rows, usage, tenantID, err := core.ExportOTLP(ctx, "spans", size,
		func(tenantID int64) ([]*schema.Row, []ingestionstats.ResourceUsage, error) {
			return mapRequest(tenantID, req)
		},
		h.producer.Publish,
	)
	if err != nil {
		return nil, err
	}
	ingestionstats.EmitUsage(h.stats, tenantID, ingestionstats.SignalSpans, usage, size)

	if scores := llmscores.ExtractFromSpans(rows); len(scores) > 0 {
		h.scoresPublisher.Enqueue(scores)
	}
	return &tracepb.ExportTraceServiceResponse{}, nil
}
