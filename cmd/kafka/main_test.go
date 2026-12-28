package main

import (
	"fmt"
	"testing"
)

func TestPollBatchSeeksToOffset(t *testing.T) {
	entries := make([]entry, 25)
	for i := range entries {
		entries[i] = entry{offset: int64(i), msg: fmt.Sprintf("m%d", i)}
	}
	if got := len(pollBatch(entries, 0)); got != 10 {
		t.Fatalf("from 0: got %d entries, want 10", got)
	}
	batch := pollBatch(entries, 20)
	if len(batch) != 5 || batch[0].([]any)[0] != int64(20) {
		t.Fatalf("from 20: got %v, want offsets 20..24", batch)
	}
	if got := pollBatch(entries, 25); len(got) != 0 {
		t.Fatalf("past tail: got %v, want empty", got)
	}
	sparse := []entry{{offset: 0}, {offset: 10}, {offset: 20}}
	batch = pollBatch(sparse, 15)
	if len(batch) != 1 || batch[0].([]any)[0] != int64(20) {
		t.Fatalf("sparse seek: got %v, want offset 20", batch)
	}
}

func BenchmarkPollTail100k(b *testing.B) {
	entries := make([]entry, 100000)
	for i := range entries {
		entries[i] = entry{offset: int64(i), msg: i}
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if got := pollBatch(entries, 99990); len(got) != 10 {
			b.Fatalf("got %d entries, want 10", len(got))
		}
	}
}
