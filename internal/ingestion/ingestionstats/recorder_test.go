package ingestionstats

import (
	"context"
	"errors"
	"testing"

	"github.com/optikklabs/ingest/internal/ingestion/ingestionstats/schema"
)

type testPublisher struct{ ids []string }

func (p *testPublisher) Publish(_ context.Context, rows []*schema.StatRow) error {
	p.ids = append(p.ids, rows[0].IncrementId)
	if len(p.ids) == 1 {
		return errors.New("lost acknowledgement")
	}
	return nil
}
func TestReplay(t *testing.T) {
	dir := t.TempDir()
	pub := &testPublisher{}
	r := HourlyRecorder{spool: dir, pub: pub, rows: map[statKey]*schema.StatRow{}}
	r.Record([]*schema.StatRow{{TenantId: 1, RecordCount: 3}})
	r.flush()
	next := HourlyRecorder{spool: dir, pub: pub}
	next.flush()
	next.flush()
	if len(pub.ids) != 2 || pub.ids[0] == "" || pub.ids[0] != pub.ids[1] {
		t.Fatal(pub.ids)
	}
}
