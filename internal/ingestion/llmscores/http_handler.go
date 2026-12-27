package llmscores

import (
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/optikklabs/ingest/internal/ingestion/core"
	"github.com/optikklabs/ingest/internal/ingestion/llmscores/schema"
	"github.com/optikklabs/ingest/internal/shared/otlp"
)

const sourceHuman = "human"

var validDataTypes = []string{typeNumeric, typeBoolean, typeCategorical}

type HumanScoreRequest struct {
	TenantID    uint32  `json:"tenantId"`
	TraceID     string  `json:"traceId"`
	SpanID      string  `json:"spanId"`
	SessionID   string  `json:"sessionId"`
	UserID      string  `json:"userId"`
	Service     string  `json:"service"`
	Environment string  `json:"environment"`
	Name        string  `json:"name"`
	DataType    string  `json:"dataType"`
	Value       float64 `json:"value"`
	StringValue string  `json:"stringValue"`
	Comment     string  `json:"comment"`
}

// HTTPHandler accepts authenticated internal score writes and publishes them
// to the llm_scores Kafka topic.
type HTTPHandler struct {
	pub core.Publisher[*schema.ScoreRow]
}

func NewHTTPHandler(pub core.Publisher[*schema.ScoreRow]) *HTTPHandler {
	return &HTTPHandler{pub: pub}
}

func (h *HTTPHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req HumanScoreRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		http.Error(w, "invalid json: "+err.Error(), http.StatusBadRequest)
		return
	}
	switch {
	case req.TenantID == 0 || strings.TrimSpace(req.TraceID) == "" || strings.TrimSpace(req.Name) == "":
		http.Error(w, "tenantId, traceId and name are required", http.StatusBadRequest)
		return
	case !slices.Contains(validDataTypes, req.DataType):
		http.Error(w, "dataType must be numeric, boolean or categorical", http.StatusBadRequest)
		return
	}
	row := &schema.ScoreRow{
		TenantId:    req.TenantID,
		TimestampNs: time.Now().UTC().UnixNano(),
		TraceId:     req.TraceID,
		SpanId:      req.SpanID,
		SessionId:   req.SessionID,
		UserId:      req.UserID,
		Service:     req.Service,
		Environment: req.Environment,
		Name:        req.Name,
		Source:      sourceHuman,
		DataType:    req.DataType,
		Value:       req.Value,
		StringValue: req.StringValue,
		Comment:     otlp.TruncateUTF8(req.Comment, maxCommentBytes),
	}
	if err := h.pub.Publish(r.Context(), []*schema.ScoreRow{row}); err != nil {
		http.Error(w, "failed to enqueue score", http.StatusBadGateway)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusAccepted)
	_, _ = w.Write([]byte("{\"ok\":true}\n"))
}
