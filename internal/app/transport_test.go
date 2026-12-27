package app

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestRequireInternalToken(t *testing.T) {
	okHandler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	})
	for _, tc := range []struct {
		name     string
		expected string
		got      string
		wantCode int
	}{
		{"valid token", "secret", "secret", http.StatusAccepted},
		{"wrong token", "secret", "wrong", http.StatusUnauthorized},
		{"missing token", "secret", "", http.StatusUnauthorized},
		{"unset expected token", "", "anything", http.StatusUnauthorized},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/internal/llm/scores", nil)
			if tc.got != "" {
				req.Header.Set("X-Internal-Token", tc.got)
			}
			rec := httptest.NewRecorder()
			requireInternalToken(tc.expected, okHandler).ServeHTTP(rec, req)
			if rec.Code != tc.wantCode {
				t.Fatalf("status = %d, want %d", rec.Code, tc.wantCode)
			}
		})
	}
}
