package logs

import (
	"testing"

	logv1 "go.opentelemetry.io/proto/otlp/logs/v1"

	"github.com/optikklabs/ingest/internal/ingestion/logs/schema"
	"github.com/optikklabs/ingest/internal/shared/fingerprint"
)

func TestLogIdentityAndSeverity(t *testing.T) {
	lr := &logv1.LogRecord{TimeUnixNano: 42, SeverityText: "error"}
	row := func(host string) *schema.Row {
		r, err := buildLogRow(1, nil, fingerprint.ResourceDimensions{Host: host}, "", "", lr)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	x, y := row("api"), row("worker")
	if x.LogId == y.LogId || x.SeverityText != "ERROR" || x.SeverityNumber != 0 {
		t.Fatal(x, y)
	}
	if resolveSeverity(&logv1.LogRecord{}) != "UNSET" {
		t.Fatal("unset severity misclassified")
	}
	lr.SeverityNumber = 1
	if r := row("api"); r.SeverityText != "TRACE" || r.AttributesString["otel.severity_text"] != "error" {
		t.Fatal(r)
	}
}

func TestBuildLogRowRejectsMissingTimestamps(t *testing.T) {
	_, err := buildLogRow(1, map[string]string{}, fingerprint.ResourceDimensions{}, "scope", "1.0", &logv1.LogRecord{})
	if err == nil {
		t.Fatal("expected error when both time_unix_nano and observed_time_unix_nano are missing")
	}
}

func TestLogTimestampBounds(t *testing.T) {
	for _, r := range []*logv1.LogRecord{{TimeUnixNano: 1 << 63}, {TimeUnixNano: 1, ObservedTimeUnixNano: 1 << 63}} {
		if _, err := buildLogRow(1, nil, fingerprint.ResourceDimensions{}, "", "", r); err == nil {
			t.Fatal(r)
		}
	}
	for _, r := range []*logv1.LogRecord{{TimeUnixNano: 42}, {ObservedTimeUnixNano: 42}} {
		row, err := buildLogRow(1, nil, fingerprint.ResourceDimensions{}, "", "", r)
		if err != nil || row.TimestampNs != 42 || row.ObservedTimestampNs != 42 {
			t.Fatal(row, err)
		}
	}
}
