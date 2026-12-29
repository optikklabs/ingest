package ingestionstats

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/optikklabs/ingest/internal/ingestion/ingestionstats/schema"
)

type countPublisher struct{ count uint64 }

func (p *countPublisher) Publish(_ context.Context, rows []*schema.StatRow) error {
	for _, row := range rows {
		p.count += row.GetRecordCount()
	}
	return nil
}

func TestFinalFlush(t *testing.T) {
	dir := t.TempDir()
	pub := &countPublisher{}
	r := HourlyRecorder{pub: pub, spool: dir + "/blocked", rows: map[statKey]*schema.StatRow{}, done: make(chan struct{}), flushInterval: time.Hour}
	if err := os.WriteFile(r.spool, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	r.Record([]*schema.StatRow{{TenantId: 1, RecordCount: 3}})
	r.flush()
	if len(r.pending) != 1 {
		t.Fatal("setup failed")
	}
	r.Record([]*schema.StatRow{{TenantId: 2, RecordCount: 7}})
	if err := os.Rename(r.spool, dir+"/unblocked"); err != nil {
		t.Fatal(err)
	}
	// Start with shutdown already signaled so run executes the final flush.
	r.Close()
	r.Close()
	r.run()
	if pub.count != 10 {
		t.Errorf("published %d of 10, %d usage keys left in memory", pub.count, len(r.rows))
	}
}
