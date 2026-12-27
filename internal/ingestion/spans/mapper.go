package spans

import (
	"bytes"
	"fmt"
	"maps"
	"slices"

	tracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	trace "go.opentelemetry.io/proto/otlp/trace/v1"

	obsmetrics "github.com/optikklabs/ingest/internal/infra/metrics"
	"github.com/optikklabs/ingest/internal/ingestion/ingestionstats"
	"github.com/optikklabs/ingest/internal/ingestion/spans/schema"
	"github.com/optikklabs/ingest/internal/shared/fingerprint"
	"github.com/optikklabs/ingest/internal/shared/otlp"
)

const maxSpanAttributes = 128

func mapRequest(tenantID int64, req *tracepb.ExportTraceServiceRequest) ([]*schema.Row, []ingestionstats.ResourceUsage, error) {
	spanCount := 0
	for _, rs := range req.GetResourceSpans() {
		for _, ss := range rs.GetScopeSpans() {
			spanCount += len(ss.GetSpans())
		}
	}
	if spanCount == 0 {
		return nil, nil, nil
	}
	rows := make([]*schema.Row, 0, spanCount)
	usage := make([]ingestionstats.ResourceUsage, 0, len(req.GetResourceSpans()))
	for _, rs := range req.GetResourceSpans() {
		var resAttrs []*commonpb.KeyValue
		if rs.Resource != nil {
			resAttrs = rs.Resource.Attributes
		}

		resMap := otlp.AttrsToMap(resAttrs)
		dims := fingerprint.ResolveResource(resMap)
		baseAttrs := resourceBaseAttrs(resMap)
		before := len(rows)
		for _, ss := range rs.GetScopeSpans() {
			for _, s := range ss.GetSpans() {
				row, err := buildSpanRow(tenantID, baseAttrs, dims, s)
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

// resourceBaseAttrs filters promoted keys and caps once per ResourceSpans,
// instead of re-copying all resource attrs for every span in the batch.
func resourceBaseAttrs(resMap map[string]string) map[string]string {
	base := make(map[string]string, len(resMap))
	for k, v := range resMap {
		if !isPromotedKey(k) {
			base[k] = v
		}
	}
	if dropped := otlp.CapStringMap(base, maxSpanAttributes); dropped > 0 {
		obsmetrics.MapperAttrsDropped.WithLabelValues("spans").Add(float64(dropped))
	}
	return base
}

func buildSpanRow(tenantID int64, baseAttrs map[string]string, dims fingerprint.ResourceDimensions, s *trace.Span) (*schema.Row, error) {
	timestampNs := s.GetStartTimeUnixNano()

	statusMsg := ""
	statusCode := trace.Status_STATUS_CODE_UNSET
	if s.Status != nil {
		statusMsg = s.Status.GetMessage()
		statusCode = s.Status.GetCode()
	}

	spanMap := otlp.AttrsToMap(s.GetAttributes())
	dur, err := spanDuration(s)
	if err != nil {
		return nil, err
	}
	if !otlp.ValidID(s.TraceId, 16) || !otlp.ValidID(s.SpanId, 8) || !otlp.ValidOptionalID(s.ParentSpanId, 8) || bytes.Equal(s.SpanId, s.ParentSpanId) {
		return nil, fmt.Errorf("span %q: invalid trace, span or parent ID", s.Name)
	}
	for _, link := range s.Links {
		if !otlp.ValidID(link.GetTraceId(), 16) || !otlp.ValidID(link.GetSpanId(), 8) {
			return nil, fmt.Errorf("span %q: invalid link IDs", s.Name)
		}
	}
	normalizeMessagingAttrs(spanMap)
	gen := extractGenAI(spanMap, dur, dims.Version)
	merged := mergeAndCapAttrs(baseAttrs, spanMap, gen.Present)
	exc := exceptionAttrs(spanMap, s.GetEvents())

	httpMethod := otlp.FirstNonEmpty(spanMap, "http.method", "http.request.method")
	httpURL := otlp.FirstNonEmpty(spanMap, "http.url", "url.full")
	httpHost := otlp.FirstNonEmpty(spanMap, "http.host", "net.host.name")
	httpStatus := otlp.FirstNonEmpty(spanMap, "http.status_code", "http.response.status_code")
	dbSystem := otlp.FirstNonEmpty(spanMap, "db.system.name", "db.system")
	dbName := otlp.FirstNonEmpty(spanMap, "db.name", "db.namespace")
	dbStatement := otlp.FirstNonEmpty(spanMap, "db.statement", "db.query.text")

	return &schema.Row{
		TenantId:            uint32(tenantID),
		TimestampNs:         int64(timestampNs),
		TraceId:             otlp.BytesToHex(s.GetTraceId()),
		SpanId:              otlp.BytesToHex(s.GetSpanId()),
		ParentSpanId:        otlp.BytesToHex(s.GetParentSpanId()),
		TraceState:          s.GetTraceState(),
		Flags:               s.GetFlags(),
		Name:                s.GetName(),
		Kind:                int32(s.GetKind()),
		DurationNano:        dur,
		HasError:            statusCode == trace.Status_STATUS_CODE_ERROR,
		StatusCode:          int32(statusCode),
		StatusMessage:       statusMsg,
		HttpUrl:             httpURL,
		HttpMethod:          httpMethod,
		HttpHost:            httpHost,
		ResponseStatusCode:  httpStatus,
		Service:             dims.Service,
		Host:                dims.Host,
		Pod:                 dims.Pod,
		ServiceVersion:      dims.Version,
		Environment:         dims.Environment,
		PeerService:         spanMap["peer.service"],
		DbSystem:            dbSystem,
		DbName:              dbName,
		DbStatement:         dbStatement,
		HttpRoute:           spanMap["http.route"],
		Attributes:          merged,
		Events:              serializeEvents(s.GetEvents()),
		Links:               serializeLinks(s.GetLinks()),
		ExceptionType:       exc["exception.type"],
		ExceptionMessage:    exc["exception.message"],
		ExceptionStacktrace: exc["exception.stacktrace"],
		ExceptionEscaped:    exc["exception.escaped"] == "true",
		GenAiSystem:         gen.System,
		GenAiOperation:      gen.Operation,
		GenAiRequestModel:   gen.RequestModel,
		GenAiResponseModel:  gen.ResponseModel,
		GenAiPrompt:         gen.Prompt,
		GenAiCompletion:     gen.Completion,
		GenAiInputTokens:    gen.InputTokens,
		GenAiOutputTokens:   gen.OutputTokens,
		IsGenAi:             gen.Present,
		LlmUserId:           gen.UserID,
		LlmSessionId:        gen.SessionID,
		LlmTags:             gen.Tags,
		LlmRelease:          gen.Release,
		LlmPromptName:       gen.PromptName,
		LlmPromptVersion:    gen.PromptVersion,
		GenAiSpanKind:       gen.SpanKind,
	}, nil
}

// mergeAndCapAttrs merges span attrs over the precomputed resource base.
// Spans with no own attrs alias baseAttrs: rows are marshaled synchronously
// in this request and never mutated afterwards, so sharing one read-only
// map across spans is safe and skips a full copy per span. genAI spans also
// drop genAIIdentityKeys, which their llm_user_id/llm_session_id hold.
func mergeAndCapAttrs(baseAttrs, spanMap map[string]string, genAI bool) map[string]string {
	keep := func(k string) bool { return !isPromotedKey(k) && (!genAI || !genAIIdentityKeys[k]) }
	hasOwn := false
	for k := range spanMap {
		if keep(k) {
			hasOwn = true
			break
		}
	}
	if !hasOwn {
		return baseAttrs
	}
	merged := make(map[string]string, len(baseAttrs)+len(spanMap))
	maps.Copy(merged, baseAttrs)
	for k, v := range spanMap {
		if keep(k) {
			merged[k] = v
		}
	}
	if dropped := otlp.CapStringMap(merged, maxSpanAttributes); dropped > 0 {
		obsmetrics.MapperAttrsDropped.WithLabelValues("spans").Add(float64(dropped))
	}
	return merged
}

// exceptionAttrs returns the attributes holding a span's exception.* keys.
// SDKs record exceptions as an "exception" span event (span.RecordError); the
// last one is the exception the span ended with. Exception keys set on the span
// itself take precedence.
func exceptionAttrs(spanMap map[string]string, events []*trace.Span_Event) map[string]string {
	if spanMap["exception.type"] != "" || spanMap["exception.message"] != "" {
		return spanMap
	}
	for _, e := range slices.Backward(events) {
		if e.GetName() == "exception" {
			return otlp.AttrsToMap(e.GetAttributes())
		}
	}
	return spanMap
}

// legacyMessagingKeys maps the current messaging semconv keys the span rollups
// read to their older names, still emitted by e.g. franz-go's kotel plugin.
var legacyMessagingKeys = []struct {
	key    string
	legacy []string
}{
	{"messaging.destination.name", []string{"messaging.source.name", "messaging.destination"}},
	{"messaging.consumer.group.name", []string{"messaging.kafka.consumer.group"}},
}

// normalizeMessagingAttrs fills the current messaging keys from their legacy
// names when only the legacy ones are set.
func normalizeMessagingAttrs(spanMap map[string]string) {
	for _, k := range legacyMessagingKeys {
		if spanMap[k.key] != "" {
			continue
		}
		if v := otlp.FirstNonEmpty(spanMap, k.legacy...); v != "" {
			spanMap[k.key] = v
		}
	}
}

func spanDuration(s *trace.Span) (uint64, error) {
	if !otlp.ValidTimestamp(s.GetStartTimeUnixNano()) || !otlp.ValidTimestamp(s.GetEndTimeUnixNano()) {
		return 0, fmt.Errorf("span %q: start and end must be positive signed Unix nanoseconds", s.GetName())
	}
	if s.EndTimeUnixNano < s.StartTimeUnixNano {
		return 0, fmt.Errorf("span %q: end_time_unix_nano (%d) is before start_time_unix_nano (%d)",
			s.GetName(), s.EndTimeUnixNano, s.StartTimeUnixNano)
	}
	return s.EndTimeUnixNano - s.StartTimeUnixNano, nil
}

func serializeEvents(events []*trace.Span_Event) []*schema.Row_SpanEvent {
	if len(events) == 0 {
		return nil
	}
	out := make([]*schema.Row_SpanEvent, 0, len(events))
	for _, e := range events {
		// Invalid optional event times must not invalidate the parent span.
		if !otlp.ValidTimestamp(e.GetTimeUnixNano()) {
			continue
		}
		out = append(out, &schema.Row_SpanEvent{
			Name:         e.Name,
			TimeUnixNano: e.TimeUnixNano,
			Attributes:   otlp.AttrsToMap(e.Attributes),
		})
	}
	return out
}

func serializeLinks(links []*trace.Span_Link) []*schema.Row_SpanLink {
	if len(links) == 0 {
		return nil
	}
	out := make([]*schema.Row_SpanLink, 0, len(links))
	for _, lk := range links {
		out = append(out, &schema.Row_SpanLink{
			TraceId:    otlp.BytesToHex(lk.TraceId),
			SpanId:     otlp.BytesToHex(lk.SpanId),
			TraceState: lk.TraceState,
			Attributes: otlp.AttrsToMap(lk.Attributes),
		})
	}
	return out
}

var promotedKeysMap = map[string]bool{
	"http.method": true, "http.request.method": true,
	"http.url": true, "url.full": true,
	"http.host": true, "net.host.name": true,
	"http.status_code": true, "http.response.status_code": true,
	"exception.type": true, "exception.message": true, "exception.stacktrace": true, "exception.escaped": true,
	"service.name": true, "host.name": true, "k8s.pod.name": true, "service.version": true, "deployment.environment": true,
	"peer.service": true, "http.route": true,
	"db.system": true, "db.system.name": true, "db.name": true, "db.namespace": true, "db.statement": true, "db.query.text": true,
	"gen_ai.provider.name": true, "gen_ai.system": true, "gen_ai.operation.name": true, "gen_ai.request.model": true, "gen_ai.response.model": true,
	"gen_ai.usage.input_tokens": true, "gen_ai.usage.output_tokens": true,
	"gen_ai.usage.prompt_tokens": true, "gen_ai.usage.completion_tokens": true,
	"gen_ai.prompt": true, "gen_ai.completion": true,
	"gen_ai.input.messages": true, "gen_ai.output.messages": true,
	"gen_ai.request.user": true, "langfuse.user.id": true,
	"gen_ai.conversation.id": true, "langfuse.session.id": true,
	"langfuse.release": true, "langfuse.trace.tags": true, "optikk.llm.tags": true,
	"langfuse.prompt.name": true, "optikk.prompt.name": true,
	"langfuse.prompt.version": true, "optikk.prompt.version": true,
	"langfuse.observation.type": true, "gen_ai.observation.type": true, "optikk.eval": true,
}

// genAIIdentityKeys are generic identity keys promoted only on GenAI spans;
// every other span keeps them in attributes.
var genAIIdentityKeys = map[string]bool{"user.id": true, "enduser.id": true, "session.id": true}

func isPromotedKey(k string) bool { return promotedKeysMap[k] }
