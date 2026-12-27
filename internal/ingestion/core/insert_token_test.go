package core

import (
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
)

func TestInsertTokenReplayBoundaries(t *testing.T) {
	rows := []*kgo.Record{{Partition: 0, Offset: 1}, {Partition: 0, Offset: 2}}
	token := dedupToken("metrics", rows)
	if token != dedupToken("metrics", []*kgo.Record{rows[1], rows[0]}) || token == dedupToken("metrics", rows[:1]) {
		t.Fatal("only identical partition ranges should share a deduplication token")
	}
}
