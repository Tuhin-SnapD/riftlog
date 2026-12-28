// Command kafka is an append-only log per key with sparse-safe offsets and
// client-committed offsets. Single node, state in memory, which is what the
// workload asks for.
package main

import (
	"log"
	"sort"
	"sync"

	"github.com/Tuhin-SnapD/riftlog/internal/maelstrom"
)

type entry struct {
	offset int64
	msg    any
}

type kafka struct {
	mu     sync.Mutex
	logs   map[string][]entry
	next   map[string]int64
	commit map[string]int64
}

func pollBatch(entries []entry, from int64) []any {
	if len(entries) == 0 {
		return []any{}
	}
	start := 0
	if from > entries[0].offset {
		if entries[len(entries)-1].offset < from {
			start = len(entries)
		} else {
			// Offsets are normally contiguous from the first entry, so
			// the starting index is direct arithmetic. Fall back to a
			// search if a gap makes that index land on the wrong offset.
			delta := from - entries[0].offset
			if delta < int64(len(entries)) && entries[int(delta)].offset == from {
				start = int(delta)
			} else {
				start = sort.Search(len(entries), func(i int) bool {
					return entries[i].offset >= from
				})
			}
		}
	}
	batch := []any{}
	for i := start; i < len(entries) && len(batch) < 10; i++ {
		e := entries[i]
		if e.offset < from {
			continue
		}
		batch = append(batch, []any{e.offset, e.msg})
	}
	return batch
}

func main() {
	n := maelstrom.New()
	k := &kafka{logs: map[string][]entry{}, next: map[string]int64{}, commit: map[string]int64{}}

	n.On("send", func(req maelstrom.Body) maelstrom.Body {
		key := maelstrom.ToStr(req["key"])
		k.mu.Lock()
		off := k.next[key]
		k.next[key] = off + 1
		k.logs[key] = append(k.logs[key], entry{offset: off, msg: req["msg"]})
		k.mu.Unlock()
		return maelstrom.Body{"type": "send_ok", "offset": off}
	})

	n.On("poll", func(req maelstrom.Body) maelstrom.Body {
		out := map[string]any{}
		k.mu.Lock()
		for key, raw := range maelstrom.ToMap(req["offsets"]) {
			from := maelstrom.ToInt(raw)
			batch := pollBatch(k.logs[key], from)
			if len(batch) > 0 {
				out[key] = batch
			}
		}
		k.mu.Unlock()
		return maelstrom.Body{"type": "poll_ok", "msgs": out}
	})

	n.On("commit_offsets", func(req maelstrom.Body) maelstrom.Body {
		k.mu.Lock()
		for key, raw := range maelstrom.ToMap(req["offsets"]) {
			if off := maelstrom.ToInt(raw); off > k.commit[key] {
				k.commit[key] = off
			}
		}
		k.mu.Unlock()
		return maelstrom.Body{"type": "commit_offsets_ok"}
	})

	committed := func(req maelstrom.Body) maelstrom.Body {
		out := map[string]any{}
		k.mu.Lock()
		for _, raw := range maelstrom.ToList(req["keys"]) {
			key := maelstrom.ToStr(raw)
			out[key] = k.commit[key]
		}
		k.mu.Unlock()
		return maelstrom.Body{"type": "list_committed_offsets_ok", "offsets": out}
	}
	n.On("list_committed_offsets", committed)
	n.On("fetch_committed_offsets", committed)

	if err := n.Run(); err != nil {
		log.Fatal(err)
	}
}
