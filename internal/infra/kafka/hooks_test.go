package kafka

import (
	"testing"

	dto "github.com/prometheus/client_model/go"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/optikklabs/ingest/internal/infra/metrics"
)

func TestDiscardedRecord(t *testing.T) {
	counter := metrics.ConsumedRecordsTotal.WithLabelValues("logs")
	value := func() float64 {
		var m dto.Metric
		if err := counter.Write(&m); err != nil {
			t.Fatal(err)
		}
		return m.GetCounter().GetValue()
	}
	before := value()
	h := hooks{}
	h.OnFetchRecordUnbuffered(&kgo.Record{Topic: "test.logs"}, false)
	if value() != before {
		t.Errorf("discarded record increased consumed count by %.0f", value()-before)
	}
	h.OnFetchRecordUnbuffered(&kgo.Record{Topic: "test.logs"}, true)
	if value() != before+1 {
		t.Fatal("missing polled record")
	}
}
