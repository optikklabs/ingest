package otlphttp

import (
	"testing"

	trace "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"
)

func TestOTLPIdentifiers(t *testing.T) {
	var s trace.Span
	if err := decodeOTLPJSON([]byte(`{"futureField":1,"traceId":"6162636465666768696A6B6C6D6E6F70","spanId":"6162636465666768","parentSpanId":"696a6b6c6d6e6f70","startTimeUnixNano":"1700000000000000001"}`), &s); err != nil {
		t.Fatal(err)
	}
	want := &trace.Span{TraceId: []byte("abcdefghijklmnop"), SpanId: []byte("abcdefgh"), ParentSpanId: []byte("ijklmnop"), StartTimeUnixNano: 1700000000000000001}
	if !proto.Equal(&s, want) {
		t.Fatalf("unexpected IDs %v", &s)
	}
}
