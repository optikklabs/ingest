package spans

import (
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"

	tracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	trace "go.opentelemetry.io/proto/otlp/trace/v1"

	"github.com/optikklabs/ingest/internal/shared/fingerprint"
	"github.com/optikklabs/ingest/internal/shared/otlp"
)

// referenceMergeAndCapAttrs is the pre-optimization per-span merge, kept as
// the baseline the precomputed-resource-base version is benchmarked against.
func referenceMergeAndCapAttrs(resMap, spanMap map[string]string) map[string]string {
	merged := make(map[string]string, len(resMap)+len(spanMap))
	for k, v := range resMap {
		if !isPromotedKey(k) {
			merged[k] = v
		}
	}
	for k, v := range spanMap {
		if !isPromotedKey(k) {
			merged[k] = v
		}
	}
	_ = otlp.CapStringMap(merged, maxSpanAttributes)
	return merged
}

func strAttr(k, v string) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: k, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: v}}}
}

// benchRequest mimics a typical batch: one resource shared by many spans,
// most spans carrying a few own attrs and some carrying none.
func benchRequest(spans int) *tracepb.ExportTraceServiceRequest {
	resAttrs := make([]*commonpb.KeyValue, 0, 12)
	for i := range 10 {
		resAttrs = append(resAttrs, strAttr(fmt.Sprintf("resource.attr.%d", i), "value"))
	}
	resAttrs = append(resAttrs, strAttr("service.name", "checkout"), strAttr("deployment.environment", "prod"))

	ss := &trace.ScopeSpans{Spans: make([]*trace.Span, 0, spans)}
	for i := range spans {
		s := &trace.Span{
			TraceId:           []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, byte(i), byte(i >> 8)},
			SpanId:            []byte{1, 2, 3, 4, 5, 6, 7, byte(i)},
			Name:              "GET /api/v1/cart",
			Kind:              trace.Span_SPAN_KIND_SERVER,
			StartTimeUnixNano: 1721900000000000000 + uint64(i),
			EndTimeUnixNano:   1721900000100000000 + uint64(i),
		}
		// Every 4th span has no own attributes (aliases the resource base).
		if i%4 != 0 {
			s.Attributes = []*commonpb.KeyValue{
				strAttr("http.method", "GET"),
				strAttr("http.route", "/api/v1/cart"),
				strAttr("app.cart.items", "3"),
			}
		}
		ss.Spans = append(ss.Spans, s)
	}
	return &tracepb.ExportTraceServiceRequest{
		ResourceSpans: []*trace.ResourceSpans{{
			Resource:   &resourcepb.Resource{Attributes: resAttrs},
			ScopeSpans: []*trace.ScopeSpans{ss},
		}},
	}
}

func TestMapRequestSharesResourceBase(t *testing.T) {
	req := benchRequest(8)
	rows, usage, err := mapRequest(1, req)
	if err != nil {
		t.Fatalf("mapRequest: %v", err)
	}
	if len(rows) != 8 {
		t.Fatalf("rows = %d, want 8", len(rows))
	}
	if len(usage) != 1 || usage[0].Records != 8 || usage[0].Service != "checkout" {
		t.Fatalf("usage = %+v, want one entry with 8 records for checkout", usage)
	}
	// Attr merge must match the per-span reference implementation.
	resMap := otlp.AttrsToMap(req.ResourceSpans[0].Resource.Attributes)
	for i, row := range rows {
		spanMap := otlp.AttrsToMap(req.ResourceSpans[0].ScopeSpans[0].Spans[i].Attributes)
		want := referenceMergeAndCapAttrs(resMap, spanMap)
		if len(row.Attributes) != len(want) {
			t.Fatalf("span %d: attrs len %d, want %d", i, len(row.Attributes), len(want))
		}
		for k, v := range want {
			if row.Attributes[k] != v {
				t.Fatalf("span %d: attr %q = %q, want %q", i, k, row.Attributes[k], v)
			}
		}
	}
	// Attr-less spans must share one map instance across the resource.
	if len(rows[0].Attributes) == 0 {
		t.Fatal("expected non-empty base attrs")
	}
	rows[0].Attributes["sharing.test"] = "shared"
	if rows[4].Attributes["sharing.test"] != "shared" {
		t.Fatal("attr-less spans do not share the resource attribute map")
	}
}

func BenchmarkMapRequest(b *testing.B) {
	req := benchRequest(200)
	b.ReportAllocs()
	for b.Loop() {
		rows, _, err := mapRequest(1, req)
		if err != nil || len(rows) != 200 {
			b.Fatalf("unexpected result: len=%d err=%v", len(rows), err)
		}
	}
}

// BenchmarkMergeAttrsReference measures the old per-span full re-copy of
// resource attrs, for comparison with the precomputed base in MapRequest.
func BenchmarkMergeAttrsReference(b *testing.B) {
	req := benchRequest(200)
	resMap := otlp.AttrsToMap(req.ResourceSpans[0].Resource.Attributes)
	spans := req.ResourceSpans[0].ScopeSpans[0].Spans
	b.ReportAllocs()
	for b.Loop() {
		for _, s := range spans {
			spanMap := otlp.AttrsToMap(s.Attributes)
			_ = referenceMergeAndCapAttrs(resMap, spanMap)
		}
	}
}

// BenchmarkMergeAttrs measures the new path over the same spans.
func BenchmarkMergeAttrs(b *testing.B) {
	req := benchRequest(200)
	resMap := otlp.AttrsToMap(req.ResourceSpans[0].Resource.Attributes)
	spans := req.ResourceSpans[0].ScopeSpans[0].Spans
	b.ReportAllocs()
	for b.Loop() {
		base := resourceBaseAttrs(resMap)
		for _, s := range spans {
			spanMap := otlp.AttrsToMap(s.Attributes)
			_ = mergeAndCapAttrs(base, spanMap, false)
		}
	}
}

func TestBuildSpanRowReadsBothDBConventions(t *testing.T) {
	for name, attrs := range map[string][]*commonpb.KeyValue{
		"legacy": {strAttr("db.system", "postgresql"), strAttr("db.name", "shop"), strAttr("db.statement", "SELECT 1")},
		"stable": {strAttr("db.system.name", "postgresql"), strAttr("db.namespace", "shop"), strAttr("db.query.text", "SELECT 1")},
	} {
		row, err := buildSpanRow(1, map[string]string{}, fingerprint.ResourceDimensions{}, &trace.Span{TraceId: []byte("0123456789abcdef"), SpanId: []byte("12345678"), StartTimeUnixNano: 1, EndTimeUnixNano: 2, Attributes: attrs})
		if err != nil {
			t.Fatalf("%s: unexpected error: %v", name, err)
		}
		if row.DbSystem != "postgresql" || row.DbName != "shop" || row.DbStatement != "SELECT 1" {
			t.Errorf("%s: db columns = %q, %q, %q", name, row.DbSystem, row.DbName, row.DbStatement)
		}
		if len(row.Attributes) != 0 {
			t.Errorf("%s: promoted db keys left in attributes: %v", name, row.Attributes)
		}
	}
}

func TestBuildSpanRowRejectsNegativeDuration(t *testing.T) {
	_, err := buildSpanRow(1, map[string]string{}, fingerprint.ResourceDimensions{}, &trace.Span{
		Name:              "bad",
		StartTimeUnixNano: 200,
		EndTimeUnixNano:   100,
	})
	if err == nil {
		t.Fatal("expected error for span with end_time_unix_nano < start_time_unix_nano")
	}
}

func TestSpanTimestampBounds(t *testing.T) {
	for _, pair := range [][2]uint64{{0, 1}, {0, 0}, {1, 0}, {1, 1 << 63}, {1 << 63, 1 << 63}} {
		if _, err := spanDuration(&trace.Span{StartTimeUnixNano: pair[0], EndTimeUnixNano: pair[1]}); err == nil {
			t.Fatal(pair)
		}
	}
	if n, err := spanDuration(&trace.Span{StartTimeUnixNano: 1, EndTimeUnixNano: 1}); err != nil || n != 0 {
		t.Fatal(n, err)
	}
}

func TestSpanIdentityAndEventTimes(t *testing.T) {
	s := &trace.Span{StartTimeUnixNano: 1, EndTimeUnixNano: 2, TraceId: []byte("0123456789abcdef"), SpanId: []byte("12345678")}
	for _, id := range [][]byte{nil, {1}, make([]byte, 8), make([]byte, 9)} {
		s.SpanId = id
		if _, err := buildSpanRow(1, nil, fingerprint.ResourceDimensions{}, s); err == nil {
			t.Errorf("accepted %v", id)
		}
	}
	events := serializeEvents([]*trace.Span_Event{{}, {TimeUnixNano: 1 << 63}, {TimeUnixNano: 1}})
	if len(events) != 1 || events[0].TimeUnixNano != 1 {
		t.Fatal(events)
	}
}

func TestSchemaSpanRoundTrip(t *testing.T) {
	addr := os.Getenv("OPTIKK_TEST_CLICKHOUSE")
	if addr == "" {
		t.Skip("requires disposable ClickHouse")
	}
	ch, err := clickhouse.Open(&clickhouse.Options{Addr: []string{addr}, Auth: clickhouse.Auth{Username: "default", Password: "localdev"}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ch.Close() }()
	req := benchRequest(1)
	span := req.ResourceSpans[0].ScopeSpans[0].Spans[0]
	span.StartTimeUnixNano = uint64(time.Now().UnixNano())
	span.EndTimeUnixNano = span.StartTimeUnixNano + 123456
	span.Attributes = []*commonpb.KeyValue{strAttr("db.system", "postgresql"), strAttr("db.name", "orders"), strAttr("db.statement", "SELECT 3")}
	rows, _, err := mapRequest(732, req)
	if err != nil {
		t.Fatal(err)
	}
	if err = NewClickHouseWriter(ch).Insert(t.Context(), rows); err != nil {
		t.Fatal(err)
	}
	var got string
	err = ch.QueryRow(t.Context(), `SELECT concat(service,'|',environment,'|',name,'|',db_system,'|',db_name,'|',db_statement,'|',toString(duration_nano)) FROM optikk.spans WHERE tenant_id=732 LIMIT 1`).Scan(&got)
	if err != nil || got != "checkout|prod|GET /api/v1/cart|postgresql|orders|SELECT 3|123456" {
		t.Fatalf("span %q: %v", got, err)
	}
}
