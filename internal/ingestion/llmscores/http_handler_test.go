package llmscores

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/optikklabs/ingest/internal/ingestion/llmscores/schema"
)

type stubScorePublisher struct {
	rows []*schema.ScoreRow
}

func (s *stubScorePublisher) Publish(_ context.Context, rows []*schema.ScoreRow) error {
	s.rows = append(s.rows, rows...)
	return nil
}

func TestHTTPHandler(t *testing.T) {
	pub := &stubScorePublisher{}
	h := NewHTTPHandler(pub)

	body := `{"tenantId":7,"traceId":"tr1","name":"quality","dataType":"numeric","value":0.9}`
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/internal/llm/scores", bytes.NewBufferString(body))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202 (%s)", rec.Code, rec.Body.String())
	}
	if len(pub.rows) != 1 || pub.rows[0].GetSource() != "human" || pub.rows[0].GetTenantId() != 7 || pub.rows[0].GetValue() != 0.9 {
		t.Fatalf("published rows = %+v", pub.rows)
	}

	bad := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/internal/llm/scores", bytes.NewBufferString(`{"tenantId":0}`))
	badRec := httptest.NewRecorder()
	h.ServeHTTP(badRec, bad)
	if badRec.Code != http.StatusBadRequest {
		t.Fatalf("bad request status = %d, want 400", badRec.Code)
	}
}

func TestHumanScoreValidation(t *testing.T) {
	for _, tc := range []struct {
		fields string
		valid  bool
	}{
		{`"dataType":"numeric"`, false},
		{`"dataType":"numeric","value":null`, false},
		{`"dataType":"boolean","value":2`, false},
		{`"dataType":"categorical","stringValue":" "`, false},
		{`"dataType":"categorical","stringValue":"x","value":0`, false},
		{`"dataType":"numeric","value":0`, true},
		{`"dataType":"boolean","value":0`, true},
		{`"dataType":"categorical","stringValue":"ok"`, true},
	} {
		pub := new(stubScorePublisher)
		body := `{"tenantId":7,"traceId":"test","name":" quality ",` + tc.fields + `}`
		r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", bytes.NewBufferString(body))
		w := httptest.NewRecorder()
		NewHTTPHandler(pub).ServeHTTP(w, r)
		if tc.valid {
			if w.Code != 202 || len(pub.rows) != 1 || pub.rows[0].Name != "quality" {
				t.Fatal(body, w.Code, pub.rows)
			}
		} else if w.Code != 400 || len(pub.rows) != 0 {
			t.Fatal(body, w.Code, pub.rows)
		}
	}
}
