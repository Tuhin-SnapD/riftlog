package main

import (
	"io"
	"sync"
	"testing"

	"github.com/Tuhin-SnapD/riftlog/internal/maelstrom"
)

func startFakePeer(t *testing.T, handler maelstrom.Handler) (*maelstrom.Node, string, func()) {
	t.Helper()
	toPeerReader, toPeerWriter := io.Pipe()
	toClientReader, toClientWriter := io.Pipe()
	client := maelstrom.NewWriter(toPeerWriter)
	client.ID = "n1"
	peer := maelstrom.NewWriter(toClientWriter)
	peer.ID = "peer"
	peer.On("sync", handler)
	go func() { _ = client.RunReader(toClientReader) }()
	go func() { _ = peer.RunReader(toPeerReader) }()
	return client, "peer", func() {
		toPeerWriter.Close()
		toClientWriter.Close()
		toPeerReader.Close()
		toClientReader.Close()
	}
}

func TestDoSyncRepairsAllEntriesInOneCall(t *testing.T) {
	var mu sync.Mutex
	requests := 0
	const total = 1000
	client, peer, cleanup := startFakePeer(t, func(req maelstrom.Body) maelstrom.Body {
		mu.Lock()
		requests++
		mu.Unlock()
		hi := int64(-1)
		if state := maelstrom.ToMap(maelstrom.ToMap(req["state"])["k"]); state != nil {
			hi = maelstrom.ToInt(state["hi"])
		}
		lo := hi + 1
		more := map[string]any{}
		complete := map[string]any{}
		entries := []any{}
		if lo < total {
			n := 0
			for off := lo; off < total && n < syncBatch; off++ {
				entries = append(entries, []any{off, "msg"})
				n++
			}
			if lo+int64(n) < total {
				more["k"] = true
				complete["k"] = false
			} else {
				complete["k"] = true
			}
		}
		resp := maelstrom.Body{"type": "sync_ok", "more": more, "complete": complete}
		if len(entries) > 0 {
			resp["entries"] = map[string]any{"k": entries}
		}
		return resp
	})
	defer cleanup()
	c := &commitlog{
		node:    client,
		logs:    map[string]map[int64]any{},
		hi:      map[string]int64{},
		missing: map[string]map[int64]bool{},
		commit:  map[string]int64{},
		syncing: map[string]bool{},
	}
	c.doSync(peer)
	if got := len(c.logs["k"]); got != total {
		t.Fatalf("entries after one doSync = %d, want %d", got, total)
	}
	mu.Lock()
	gotRequests := requests
	mu.Unlock()
	if gotRequests != 4 {
		t.Fatalf("sync requests = %d, want 4 (256+256+256+232)", gotRequests)
	}
}

func TestDoSyncDoesNotLoopWhenNothingMissing(t *testing.T) {
	var mu sync.Mutex
	requests := 0
	client, peer, cleanup := startFakePeer(t, func(req maelstrom.Body) maelstrom.Body {
		mu.Lock()
		requests++
		mu.Unlock()
		return maelstrom.Body{"type": "sync_ok"}
	})
	defer cleanup()
	c := &commitlog{
		node:    client,
		logs:    map[string]map[int64]any{"k": {0: "msg"}},
		hi:      map[string]int64{"k": 0},
		missing: map[string]map[int64]bool{},
		commit:  map[string]int64{},
		syncing: map[string]bool{},
	}
	c.doSync(peer)
	mu.Lock()
	gotRequests := requests
	mu.Unlock()
	if gotRequests != 1 {
		t.Fatalf("sync requests = %d, want 1", gotRequests)
	}
}

func TestSyncDigestFillsHolesBeforeHigherEntries(t *testing.T) {
	c := &commitlog{
		node: maelstrom.NewWriter(io.Discard),
		logs: map[string]map[int64]any{"k": {}},
	}
	for off := int64(0); off <= 1000; off++ {
		c.logs["k"][off] = "msg"
	}
	resp := c.syncDigest(maelstrom.Body{"state": map[string]any{
		"k": map[string]any{"hi": 200, "holes": []any{0, 100}},
	}})
	entries := maelstrom.ToList(maelstrom.ToMap(resp["entries"])["k"])
	if len(entries) != syncBatch {
		t.Fatalf("entries = %d, want %d", len(entries), syncBatch)
	}
	first := maelstrom.ToInt(maelstrom.ToList(entries[0])[0])
	second := maelstrom.ToInt(maelstrom.ToList(entries[1])[0])
	if first != 0 || second != 100 {
		t.Fatalf("first offsets = %d,%d, want holes 0,100", first, second)
	}
	if !maelstrom.ToMap(resp["more"])["k"].(bool) {
		t.Fatal("more[k] should be true for a truncated response")
	}
}
