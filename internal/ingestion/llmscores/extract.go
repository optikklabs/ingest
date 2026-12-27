package llmscores

import (
	"strconv"
	"strings"

	"github.com/optikklabs/ingest/internal/ingestion/llmscores/schema"
	spansschema "github.com/optikklabs/ingest/internal/ingestion/spans/schema"
	"github.com/optikklabs/ingest/internal/shared/otlp"
)

const (
	sourceOTel = "otel"

	typeNumeric     = "numeric"
	typeBoolean     = "boolean"
	typeCategorical = "categorical"

	maxCommentBytes = 2048
)

func ExtractFromSpans(rows []*spansschema.Row) []*schema.ScoreRow {
	var out []*schema.ScoreRow
	for _, row := range rows {
		for _, ev := range row.GetEvents() {
			switch ev.GetName() {
			case "gen_ai.evaluation.result":
				if s := otelScore(row, ev.GetAttributes()); s != nil {
					out = append(out, s)
				}
			case "langfuse.score":
				if s := langfuseScore(row, ev.GetAttributes()); s != nil {
					out = append(out, s)
				}
			}
		}
	}
	return out
}

func otelScore(row *spansschema.Row, attrs map[string]string) *schema.ScoreRow {
	name := strings.TrimSpace(attrs["gen_ai.evaluation.name"])
	if name == "" {
		return nil
	}
	s := baseScore(row, name)
	s.Comment = otlp.TruncateUTF8(attrs["gen_ai.evaluation.explanation"], maxCommentBytes)
	return assignValue(s, attrs["gen_ai.evaluation.score.value"], attrs["gen_ai.evaluation.score.label"])
}

func langfuseScore(row *spansschema.Row, attrs map[string]string) *schema.ScoreRow {
	name := strings.TrimSpace(attrs["langfuse.score.name"])
	if name == "" {
		return nil
	}
	s := baseScore(row, name)
	s.Comment = otlp.TruncateUTF8(attrs["langfuse.score.comment"], maxCommentBytes)
	if dt := attrs["langfuse.score.dataType"]; dt != "" {
		s.DataType = normalizeType(dt)
	}
	return assignValue(s, attrs["langfuse.score.value"], attrs["langfuse.score.stringValue"])
}

func baseScore(row *spansschema.Row, name string) *schema.ScoreRow {
	return &schema.ScoreRow{
		TenantId:    row.GetTenantId(),
		TimestampNs: row.GetTimestampNs(),
		TraceId:     row.GetTraceId(),
		SpanId:      row.GetSpanId(),
		SessionId:   row.GetLlmSessionId(),
		UserId:      row.GetLlmUserId(),
		Service:     row.GetService(),
		Environment: row.GetEnvironment(),
		Name:        name,
		Source:      sourceOTel,
	}
}

// Scores from span events follow the same value rules as human scores.
// A malformed optional event must not discard its parent span.
func assignValue(s *schema.ScoreRow, raw, label string) *schema.ScoreRow {
	raw, label = strings.TrimSpace(raw), strings.TrimSpace(label)
	var value *float64
	if s.DataType != typeCategorical && raw != "" {
		if v, err := strconv.ParseFloat(raw, 64); err == nil {
			value = &v
			if s.DataType == "" {
				s.DataType = typeNumeric
			}
		}
	}
	if value == nil {
		if label == "" {
			label = raw
		}
		if s.DataType == "" || s.DataType == typeBoolean {
			switch strings.ToLower(label) {
			case "true", "pass", "yes":
				s.DataType = typeBoolean
				value = new(1.0)
			case "false", "fail", "no":
				s.DataType = typeBoolean
				value = new(0.0)
			}
		}
		if s.DataType == "" {
			s.DataType = typeCategorical
		}
	}
	if validateScore(s.DataType, value, label) != "" {
		return nil
	}
	s.StringValue = label
	if value != nil {
		s.Value = *value
	}
	return s
}

func normalizeType(dt string) string {
	switch strings.ToLower(dt) {
	case "numeric", "number":
		return typeNumeric
	case "boolean", "bool":
		return typeBoolean
	default:
		return typeCategorical
	}
}
