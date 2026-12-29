package core

import (
	"context"
	"errors"
	"testing"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/optikklabs/ingest/internal/ingestion/ingestionstats/schema"
)

type failedInsert struct{}

func (failedInsert) Insert(context.Context, []*schema.StatRow) error {
	return errors.New("insert failed")
}

type partialPublish struct{ records []*kgo.Record }

func (p *partialPublish) PublishBatch(_ context.Context, recs []*kgo.Record) kgo.ProduceResults {
	p.records = recs
	return kgo.ProduceResults{{}, {Err: kerr.MessageTooLarge}, {Err: context.DeadlineExceeded}}
}

func TestMixedOutcomes(t *testing.T) {
	p := &partialPublish{}
	handle := NewInsertHandler("logs", failedInsert{}, NewDLQ(p, "dlq", "logs"), func() *schema.StatRow { return &schema.StatRow{} })
	records := []*kgo.Record{{Topic: "logs", Partition: 2, Offset: 42}, {Value: []byte{255}}, {}, {}}
	out := handle(t.Context(), records)
	if out.Malformed != 1 || out.Parked != 1 || out.Rejected != 1 || out.Unconfirmed != 1 || len(p.records) != 3 || records[1].Value[0] != 255 {
		t.Fatal(out)
	}
	headers := map[string]string{}
	for _, h := range p.records[0].Headers {
		headers[h.Key] = string(h.Value)
	}
	if headers["x-source-topic"] != "logs" || headers["x-source-partition"] != "2" || headers["x-source-offset"] != "42" {
		t.Fatal(headers)
	}
}

func TestPanicAfterMalformedRecord(t *testing.T) {
	p := &partialPublish{}
	calls := 0
	handle := NewInsertHandler("logs", failedInsert{}, NewDLQ(p, "dlq", "logs"), func() *schema.StatRow {
		calls++
		if calls == 3 {
			panic("decode")
		}
		return &schema.StatRow{}
	})
	records := []*kgo.Record{{Key: []byte("a")}, {Value: []byte{255}}, {Key: []byte("b")}, {Key: []byte("c")}}
	out := handle(t.Context(), records)
	if out.Malformed != 1 || len(p.records) != 3 || string(p.records[0].Key)+string(p.records[1].Key)+string(p.records[2].Key) != "abc" {
		t.Fatal(out, p.records)
	}
}

func TestExportBudgets(t *testing.T) {
	b := byteBudget{active: map[int64]int{}}
	for id := range int64(globalBytes / tenantBytes) {
		if b.reserve(id, tenantBytes) != "" || b.reserve(id, 1) != "tenant" {
			t.Fatal(id)
		}
	}
	if b.reserve(99, 1) != "global" {
		t.Fatal("global budget exceeded")
	}
	b.release(0, tenantBytes)
	if b.reserve(99, 1) != "" || len(b.active) != globalBytes/tenantBytes {
		t.Fatal("capacity or tenant key leaked")
	}
}
