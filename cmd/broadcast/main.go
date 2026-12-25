// Command broadcast answers the Gossip Glomers "broadcast" workload
// (challenges 3a-3d): an eventually consistent grow-only set.
//
// A broadcast is applied locally and acknowledged at once, then pushed to the
// node's neighbours in the background. A push carries only the elements the
// neighbour is believed to be missing, and the reply carries the elements the
// sender is believed to be missing, so one exchange repairs both directions.
// A periodic anti-entropy pass re-pushes whatever is still outstanding, which
// is what heals a partition once it lifts.
package main

import (
	"log"
	"sort"
	"sync"
	"time"

	"github.com/Tuhin-SnapD/commitlog/internal/maelstrom"
)

type set map[int64]struct{}

type broadcaster struct {
	node *maelstrom.Node

	mu        sync.Mutex
	msgs      set
	peerHas   map[string]set
	neighbors []string
	inflight  map[string]bool
}

func main() {
	n := maelstrom.New()
	b := &broadcaster{
		node:     n,
		msgs:     set{},
		peerHas:  map[string]set{},
		inflight: map[string]bool{},
	}

	n.On("topology", func(req maelstrom.Body) maelstrom.Body {
		topo := maelstrom.ToMap(req["topology"])
		b.mu.Lock()
		b.neighbors = nil
		if raw, ok := topo[n.ID]; ok {
			for _, v := range maelstrom.ToList(raw) {
				b.neighbors = append(b.neighbors, maelstrom.ToStr(v))
			}
		}
		if len(b.neighbors) == 0 {
			b.neighbors = append([]string{}, n.Peers...)
		}
		for _, p := range b.neighbors {
			if b.peerHas[p] == nil {
				b.peerHas[p] = set{}
			}
		}
		b.mu.Unlock()
		return maelstrom.Body{"type": "topology_ok"}
	})

	n.On("broadcast", func(req maelstrom.Body) maelstrom.Body {
		msg := maelstrom.ToInt(req["message"])
		b.mu.Lock()
		b.msgs[msg] = struct{}{}
		peers := append([]string{}, b.neighbors...)
		if len(peers) == 0 {
			peers = append([]string{}, n.Peers...)
		}
		b.mu.Unlock()
		for _, p := range peers {
			go b.push(p)
		}
		return maelstrom.Body{"type": "broadcast_ok"}
	})

	n.On("read", func(req maelstrom.Body) maelstrom.Body {
		b.mu.Lock()
		out := make([]int64, 0, len(b.msgs))
		for m := range b.msgs {
			out = append(out, m)
		}
		b.mu.Unlock()
		sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
		return maelstrom.Body{"type": "read_ok", "messages": out}
	})

	n.On("gossip", func(req maelstrom.Body) maelstrom.Body {
		b.mu.Lock()
		for _, v := range maelstrom.ToList(req["msgs"]) {
			b.msgs[maelstrom.ToInt(v)] = struct{}{}
		}
		back := b.deltaLocked(maelstrom.ToStr(req["from"]))
		b.mu.Unlock()
		return maelstrom.Body{"type": "gossip_ok", "msgs": back}
	})

	go b.antiEntropy()

	if err := n.Run(); err != nil {
		log.Fatal(err)
	}
}

// deltaLocked returns the elements peer is not yet known to hold.
func (b *broadcaster) deltaLocked(peer string) []int64 {
	have := b.peerHas[peer]
	if have == nil {
		have = set{}
		b.peerHas[peer] = have
	}
	out := []int64{}
	for m := range b.msgs {
		if _, ok := have[m]; !ok {
			out = append(out, m)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func (b *broadcaster) push(peer string) {
	b.mu.Lock()
	if b.inflight[peer] {
		b.mu.Unlock()
		return
	}
	delta := b.deltaLocked(peer)
	if len(delta) == 0 {
		b.mu.Unlock()
		return
	}
	b.inflight[peer] = true
	b.mu.Unlock()
	defer func() {
		b.mu.Lock()
		b.inflight[peer] = false
		b.mu.Unlock()
	}()

	resp, err := b.node.Call(peer, maelstrom.Body{"type": "gossip", "from": b.node.ID, "msgs": delta}, 2*time.Second)
	if err != nil {
		return
	}
	b.mu.Lock()
	have := b.peerHas[peer]
	if have == nil {
		have = set{}
		b.peerHas[peer] = have
	}
	for _, m := range delta {
		have[m] = struct{}{}
	}
	for _, v := range maelstrom.ToList(resp["msgs"]) {
		m := maelstrom.ToInt(v)
		b.msgs[m] = struct{}{}
		have[m] = struct{}{}
	}
	b.mu.Unlock()
}

func (b *broadcaster) antiEntropy() {
	for range time.Tick(150 * time.Millisecond) {
		b.mu.Lock()
		peers := append([]string{}, b.neighbors...)
		if len(peers) == 0 {
			peers = append([]string{}, b.node.Peers...)
		}
		b.mu.Unlock()
		for _, p := range peers {
			go b.push(p)
		}
	}
}
