// Command gcounter answers the Gossip Glomers "g-counter" workload
// (challenge 4): a grow-only counter that stays readable during a partition.
//
// Each node owns one entry of the counter map. An add bumps the local entry
// and is acknowledged immediately; the whole map is gossiped on a short timer
// and merged with a per-node max, so the map only ever grows towards the true
// value and a read is always the sum of what this node knows.
package main

import (
	"log"
	"sync"
	"time"

	"github.com/Tuhin-SnapD/commitlog/internal/maelstrom"
)

type gcounter struct {
	node *maelstrom.Node

	mu     sync.Mutex
	counts map[string]int64
	dirty  bool
}

func main() {
	n := maelstrom.New()
	g := &gcounter{node: n, counts: map[string]int64{}}

	n.On("add", func(req maelstrom.Body) maelstrom.Body {
		delta := maelstrom.ToInt(req["delta"])
		g.mu.Lock()
		g.counts[n.ID] += delta
		g.dirty = true
		g.mu.Unlock()
		return maelstrom.Body{"type": "add_ok"}
	})

	n.On("read", func(req maelstrom.Body) maelstrom.Body {
		g.mu.Lock()
		var total int64
		for _, v := range g.counts {
			total += v
		}
		g.mu.Unlock()
		return maelstrom.Body{"type": "read_ok", "value": total}
	})

	n.On("gc_merge", func(req maelstrom.Body) maelstrom.Body {
		g.mu.Lock()
		for node, v := range maelstrom.ToMap(req["counts"]) {
			if val := maelstrom.ToInt(v); val > g.counts[node] {
				g.counts[node] = val
			}
		}
		snapshot := make(map[string]int64, len(g.counts))
		for k, v := range g.counts {
			snapshot[k] = v
		}
		g.mu.Unlock()
		return maelstrom.Body{"type": "gc_merge_ok", "counts": snapshot}
	})

	go g.gossip()

	if err := n.Run(); err != nil {
		log.Fatal(err)
	}
}

func (g *gcounter) gossip() {
	for range time.Tick(50 * time.Millisecond) {
		g.mu.Lock()
		dirty := g.dirty
		g.dirty = false
		snapshot := make(map[string]int64, len(g.counts))
		for k, v := range g.counts {
			snapshot[k] = v
		}
		g.mu.Unlock()
		if !dirty {
			continue
		}
		for _, p := range g.node.Peers {
			peer := p
			go func() {
				resp, err := g.node.Call(peer, maelstrom.Body{"type": "gc_merge", "counts": snapshot}, 2*time.Second)
				if err != nil {
					g.mu.Lock()
					g.dirty = true
					g.mu.Unlock()
					return
				}
				g.mu.Lock()
				for node, v := range maelstrom.ToMap(resp["counts"]) {
					if val := maelstrom.ToInt(v); val > g.counts[node] {
						g.counts[node] = val
					}
				}
				g.mu.Unlock()
			}()
		}
	}
}
