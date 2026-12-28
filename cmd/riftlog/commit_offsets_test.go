package main

import (
	"io"
	"sync"
	"testing"

	"github.com/Tuhin-SnapD/riftlog/internal/maelstrom"
)

func TestCommitOffsetsReportsCommittedAndFailedKeys(t *testing.T) {
	toKVReader, toKVWriter := io.Pipe()
	toClientReader, toClientWriter := io.Pipe()
	client := maelstrom.NewWriter(toKVWriter)
	client.ID = "n1"
	kv := maelstrom.NewWriter(toClientWriter)
	kv.ID = "lin-kv"

	var mu sync.Mutex
	values := map[string]int64{}
	kv.On("read", func(req maelstrom.Body) maelstrom.Body {
		key := maelstrom.ToStr(req["key"])
		mu.Lock()
		v := values[key]
		mu.Unlock()
		return maelstrom.Body{"type": "read_ok", "value": v}
	})
	kv.On("cas", func(req maelstrom.Body) maelstrom.Body {
		key := maelstrom.ToStr(req["key"])
		if key == commitPrefix+"b" {
			return maelstrom.Body{"type": "error", "text": "simulated lin-kv failure"}
		}
		mu.Lock()
		values[key] = maelstrom.ToInt(req["to"])
		mu.Unlock()
		return maelstrom.Body{"type": "cas_ok"}
	})
	go func() { _ = client.RunReader(toClientReader) }()
	go func() { _ = kv.RunReader(toKVReader) }()
	defer func() {
		toKVWriter.Close()
		toClientWriter.Close()
		toKVReader.Close()
		toClientReader.Close()
	}()

	c := &commitlog{
		node:   client,
		logs:   map[string]map[int64]any{},
		commit: map[string]int64{},
	}
	resp := c.commitOffsets(maelstrom.Body{"offsets": map[string]any{"b": 2, "a": 1}})
	if resp["type"] != "error" || resp["code"] != "unavailable" {
		t.Fatalf("response = %v, want error/unavailable", resp)
	}
	if maelstrom.ToStr(resp["failed"]) != "b" {
		t.Fatalf("failed = %v, want b", resp["failed"])
	}
	committed := maelstrom.ToMap(resp["committed"])
	if len(committed) != 1 {
		t.Fatalf("committed = %v, want only a", committed)
	}
	if off, ok := committed["a"]; !ok || maelstrom.ToInt(off) != 1 {
		t.Fatalf("committed = %v, want a=1", committed)
	}
	if off, ok := c.cachedCommit("a"); !ok || off != 1 {
		t.Fatalf("cached commit for a = %d (ok=%v), want 1", off, ok)
	}
	if _, ok := c.cachedCommit("b"); ok {
		t.Fatal("b should not be cached as committed")
	}
}
