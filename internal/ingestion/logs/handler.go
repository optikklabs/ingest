package logs

import (
	"context"

	"google.golang.org/protobuf/proto"

	logspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"

	"github.com/optikklabs/ingest/internal/ingestion/core"
	"github.com/optikklabs/ingest/internal/ingestion/ingestionstats"
	"github.com/optikklabs/ingest/internal/ingestion/logs/schema"
)

type Handler struct {
	logspb.UnimplementedLogsServiceServer
	producer core.Publisher[*schema.Row]
	stats    ingestionstats.Recorder
}

func NewHandler(p core.Publisher[*schema.Row], stats ingestionstats.Recorder) *Handler {
	return &Handler{
		producer: p,
		stats:    stats,
	}
}

func (h *Handler) Export(ctx context.Context, req *logspb.ExportLogsServiceRequest) (*logspb.ExportLogsServiceResponse, error) {
	size := proto.Size(req)
	_, usage, tenantID, err := core.ExportOTLP(ctx, "logs", size,
		func(tenantID int64) ([]*schema.Row, []ingestionstats.ResourceUsage, error) {
			return mapRequest(tenantID, req)
		},
		h.producer.Publish,
	)
	if err != nil {
		return nil, err
	}
	ingestionstats.EmitUsage(h.stats, tenantID, ingestionstats.SignalLogs, usage, size)
	return &logspb.ExportLogsServiceResponse{}, nil
}
