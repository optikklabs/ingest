package llmscores

import (
	"strings"
	"testing"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"

	spansschema "github.com/optikklabs/ingest/internal/ingestion/spans/schema"
)

// A comment cut mid-rune makes proto.Marshal fail, which would drop the whole
// scores batch on publish.
func TestExtractFromSpansCapsCommentOnRuneBoundary(t *testing.T) {
	comment := strings.Repeat("a", maxCommentBytes-1) + "é" // 2-byte rune straddles the cap
	rows := []*spansschema.Row{{
		TenantId: 1,
		TraceId:  "trace",
		Events: []*spansschema.Row_SpanEvent{{
			Name: "gen_ai.evaluation.result",
			Attributes: map[string]string{
				"gen_ai.evaluation.name":        "relevance",
				"gen_ai.evaluation.score.value": "0.9",
				"gen_ai.evaluation.explanation": comment,
			},
		}},
	}}

	scores := ExtractFromSpans(rows)
	if len(scores) != 1 {
		t.Fatalf("got %d scores, want 1", len(scores))
	}
	got := scores[0].GetComment()
	if len(got) > maxCommentBytes || !utf8.ValidString(got) {
		t.Fatalf("comment not capped on a rune boundary: len=%d valid=%v", len(got), utf8.ValidString(got))
	}
	if _, err := proto.Marshal(scores[0]); err != nil {
		t.Fatalf("score row does not marshal: %v", err)
	}
}

func TestEventScoreTypes(t *testing.T) {
	row := &spansschema.Row{}
	for _, tc := range []struct {
		kind, raw, label string
		valid            bool
	}{
		{"numeric", "NaN", "", false}, {"numeric", "", "", false}, {"boolean", "2", "", false}, {"categorical", "", " ", false},
		{"categorical", "1", "one", true}, {"numeric", "0", "", true}, {"boolean", "false", "", true},
	} {
		s := langfuseScore(row, map[string]string{"langfuse.score.name": " fixture ", "langfuse.score.dataType": tc.kind, "langfuse.score.value": tc.raw, "langfuse.score.stringValue": tc.label})
		if (s != nil) != tc.valid || s != nil && (s.Name != "fixture" || s.DataType != tc.kind || tc.kind == "categorical" && s.StringValue != "one") {
			t.Fatal(tc, s)
		}
	}
}
