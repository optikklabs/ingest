package logs

import (
	"crypto/rand"
	"errors"
	"strings"

	logspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logv1 "go.opentelemetry.io/proto/otlp/logs/v1"

	obsmetrics "github.com/optikklabs/ingest/internal/infra/metrics"
	"github.com/optikklabs/ingest/internal/ingestion/ingestionstats"
	"github.com/optikklabs/ingest/internal/ingestion/logs/schema"
	"github.com/optikklabs/ingest/internal/shared/fingerprint"
	"github.com/optikklabs/ingest/internal/shared/otlp"
	"github.com/optikklabs/ingest/internal/shared/timebucket"
)

const (
	nsPerSecond      = 1_000_000_000
	maxLogAttributes = 128
)

func mapRequest(tenantID int64, req *logspb.ExportLogsServiceRequest) ([]*schema.Row, []ingestionstats.ResourceUsage, error) {
	var rows []*schema.Row
	usage := make([]ingestionstats.ResourceUsage, 0, len(req.GetResourceLogs()))
	for _, rl := range req.GetResourceLogs() {
		var resAttrs []*commonpb.KeyValue
		if rl.Resource != nil {
			resAttrs = rl.Resource.Attributes
		}

		res := otlp.AttrsToMap(resAttrs)
		dims := fingerprint.ResolveResource(res)
		before := len(rows)
		for _, sl := range rl.GetScopeLogs() {
			scopeName, scopeVersion := "", ""
			if sl.GetScope() != nil {
				scopeName = sl.GetScope().GetName()
				scopeVersion = sl.GetScope().GetVersion()
			}
			for _, lr := range sl.GetLogRecords() {
				row, err := buildLogRow(tenantID, res, dims, scopeName, scopeVersion, lr)
				if err != nil {
					return nil, nil, err
				}
				rows = append(rows, row)
			}
		}
		if n := len(rows) - before; n > 0 {
			usage = append(usage, ingestionstats.ResourceUsage{Service: dims.Service, Environment: dims.Environment, Records: uint64(n)})
		}
	}
	return rows, usage, nil
}

func buildLogRow(tenantID int64, res map[string]string, dims fingerprint.ResourceDimensions, scopeName, scopeVersion string, lr *logv1.LogRecord) (*schema.Row, error) {
	tsNs := lr.GetTimeUnixNano()
	if tsNs == 0 {
		tsNs = lr.GetObservedTimeUnixNano()
	}
	if tsNs == 0 {
		return nil, errors.New("log record is missing both time_unix_nano and observed_time_unix_nano")
	}
	observedNs := lr.GetObservedTimeUnixNano()
	if observedNs == 0 {
		observedNs = tsNs
	}
	if !otlp.ValidTimestamp(tsNs) || !otlp.ValidTimestamp(observedNs) {
		return nil, errors.New("log timestamps must be positive signed Unix nanoseconds")
	}
	tsBucket := timebucket.BucketStart(int64(tsNs / nsPerSecond))

	attrStr, attrNum, attrBool, dropped := otlp.TypedAttrs(lr.GetAttributes(), maxLogAttributes)
	if dropped > 0 {
		obsmetrics.MapperAttrsDropped.WithLabelValues("logs").Add(float64(dropped))
	}
	sevNum := uint32(lr.GetSeverityNumber())

	if !otlp.ValidOptionalID(lr.TraceId, 16) || !otlp.ValidOptionalID(lr.SpanId, 8) {
		return nil, errors.New("invalid log trace or span ID")
	}
	traceID := otlp.BytesToHex(lr.GetTraceId())
	body := otlp.AnyValueString(lr.GetBody())
	// Assign once before Kafka so redelivery retains identity, even for identical messages.
	logID := rand.Text()
	severity := resolveSeverity(lr)
	if raw := lr.GetSeverityText(); raw != "" && raw != severity {
		if attrStr == nil {
			attrStr = map[string]string{}
		}
		if _, ok := attrStr["otel.severity_text"]; !ok {
			attrStr["otel.severity_text"] = raw
		}
	}

	return &schema.Row{
		TenantId:            uint32(tenantID),
		TsBucket:            tsBucket,
		TimestampNs:         int64(tsNs),
		ObservedTimestampNs: observedNs,
		TraceId:             traceID,
		SpanId:              otlp.BytesToHex(lr.GetSpanId()),
		TraceFlags:          lr.GetFlags(),
		SeverityText:        severity,
		SeverityNumber:      sevNum,
		Body:                body,
		AttributesString:    attrStr,
		AttributesNumber:    attrNum,
		AttributesBool:      attrBool,
		Resource:            res,
		LogId:               logID,
		ScopeName:           scopeName,
		ScopeVersion:        scopeVersion,
		Service:             dims.Service,
		Host:                dims.Host,
		Pod:                 dims.Pod,
		Container:           dims.Container,
		Environment:         dims.Environment,
	}, nil
}

// Numeric severity takes precedence. Text-only input uses the same ladder.
func resolveSeverity(lr *logv1.LogRecord) string {
	n := int(lr.GetSeverityNumber())
	switch {
	case n <= 0 || n > 24:
		switch text := strings.ToUpper(strings.TrimSpace(lr.GetSeverityText())); text {
		case "TRACE", "DEBUG", "INFO", "WARN", "ERROR", "FATAL":
			return text
		case "WARNING":
			return "WARN"
		case "ERR":
			return "ERROR"
		default:
			return "UNSET"
		}
	case n <= 4:
		return "TRACE"
	case n <= 8:
		return "DEBUG"
	case n <= 12:
		return "INFO"
	case n <= 16:
		return "WARN"
	case n <= 20:
		return "ERROR"
	default:
		return "FATAL"
	}
}
