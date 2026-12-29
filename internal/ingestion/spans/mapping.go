package spans

import (
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"

	"github.com/optikklabs/ingest/internal/ingestion/core"
	"github.com/optikklabs/ingest/internal/ingestion/spans/schema"
)

const chTable = "optikk.spans"

var columns = []struct {
	name  string
	value func(*schema.Row) any
}{
	{"tenant_id", func(r *schema.Row) any { return r.GetTenantId() }},
	{"timestamp", func(r *schema.Row) any { return time.Unix(0, r.GetTimestampNs()) }},
	{"trace_id", func(r *schema.Row) any { return r.GetTraceId() }},
	{"span_id", func(r *schema.Row) any { return r.GetSpanId() }},
	{"parent_span_id", func(r *schema.Row) any { return r.GetParentSpanId() }},
	{"trace_state", func(r *schema.Row) any { return r.GetTraceState() }},
	{"flags", func(r *schema.Row) any { return r.GetFlags() }},
	{"name", func(r *schema.Row) any { return r.GetName() }},
	{"kind", func(r *schema.Row) any { return int8(r.GetKind()) }},
	{"duration_nano", func(r *schema.Row) any { return r.GetDurationNano() }},
	{"has_error", func(r *schema.Row) any { return r.GetHasError() }},
	{"status_code", func(r *schema.Row) any { return int16(r.GetStatusCode()) }},
	{"status_message", func(r *schema.Row) any { return r.GetStatusMessage() }},
	{"http_url", func(r *schema.Row) any { return r.GetHttpUrl() }},
	{"http_method", func(r *schema.Row) any { return r.GetHttpMethod() }},
	{"http_host", func(r *schema.Row) any { return r.GetHttpHost() }},
	{"response_status_code", func(r *schema.Row) any { return r.GetResponseStatusCode() }},
	{"service", func(r *schema.Row) any { return r.GetService() }},
	{"host", func(r *schema.Row) any { return r.GetHost() }},
	{"pod", func(r *schema.Row) any { return r.GetPod() }},
	{"service_version", func(r *schema.Row) any { return r.GetServiceVersion() }},
	{"environment", func(r *schema.Row) any { return r.GetEnvironment() }},
	{"peer_service", func(r *schema.Row) any { return r.GetPeerService() }},
	{"db_system", func(r *schema.Row) any { return r.GetDbSystem() }},
	{"db_name", func(r *schema.Row) any { return r.GetDbName() }},
	{"db_statement", func(r *schema.Row) any { return r.GetDbStatement() }},
	{"http_route", func(r *schema.Row) any { return r.GetHttpRoute() }},
	{"attributes", func(r *schema.Row) any { return r.GetAttributes() }},
	{"events", func(r *schema.Row) any { return r.GetEvents() }},
	{"links", func(r *schema.Row) any { return r.GetLinks() }},
	{"exception_type", func(r *schema.Row) any { return r.GetExceptionType() }},
	{"exception_message", func(r *schema.Row) any { return r.GetExceptionMessage() }},
	{"exception_stacktrace", func(r *schema.Row) any { return r.GetExceptionStacktrace() }},
	{"exception_escaped", func(r *schema.Row) any { return r.GetExceptionEscaped() }},
	{"gen_ai_system", func(r *schema.Row) any { return r.GetGenAiSystem() }},
	{"gen_ai_operation", func(r *schema.Row) any { return r.GetGenAiOperation() }},
	{"gen_ai_request_model", func(r *schema.Row) any { return r.GetGenAiRequestModel() }},
	{"gen_ai_response_model", func(r *schema.Row) any { return r.GetGenAiResponseModel() }},
	{"gen_ai_input_tokens", func(r *schema.Row) any { return r.GetGenAiInputTokens() }},
	{"gen_ai_output_tokens", func(r *schema.Row) any { return r.GetGenAiOutputTokens() }},
	{"is_gen_ai", func(r *schema.Row) any { return r.GetIsGenAi() }},
	{"gen_ai_prompt", func(r *schema.Row) any { return r.GetGenAiPrompt() }},
	{"gen_ai_completion", func(r *schema.Row) any { return r.GetGenAiCompletion() }},
	{"llm_user_id", func(r *schema.Row) any { return r.GetLlmUserId() }},
	{"llm_session_id", func(r *schema.Row) any { return r.GetLlmSessionId() }},
	{"llm_tags", func(r *schema.Row) any { return r.GetLlmTags() }},
	{"llm_release", func(r *schema.Row) any { return r.GetLlmRelease() }},
	{"llm_prompt_name", func(r *schema.Row) any { return r.GetLlmPromptName() }},
	{"llm_prompt_version", func(r *schema.Row) any { return r.GetLlmPromptVersion() }},
	{"gen_ai_span_kind", func(r *schema.Row) any { return r.GetGenAiSpanKind() }},
}

func NewClickHouseWriter(ch clickhouse.Conn) *core.ClickHouseWriter[*schema.Row] {
	names := make([]string, len(columns))
	for i, c := range columns {
		names[i] = c.name
	}
	return core.NewClickHouseWriter(ch, chTable, names, func(r *schema.Row, dst []any) {
		for i, c := range columns {
			dst[i] = c.value(r)
		}
	})
}
