// Command kafka answers the Gossip Glomers "kafka" workload (challenge 5): an
// append-only log per key with sparse-safe offsets and client-committed
// offsets. Single node, state in memory, which is what the workload asks for.
package main

import (
	"log"
	"sync"

	"github.com/Tuhin-SnapD/commitlog/internal/maelstrom"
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
			batch := []any{}
			for _, e := range k.logs[key] {
				if e.offset < from {
					continue
				}
				batch = append(batch, []any{e.offset, e.msg})
				if len(batch) >= 10 {
					break
				}
			}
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
