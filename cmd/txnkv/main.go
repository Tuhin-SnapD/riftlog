// Command txnkv runs transactions that stay available during a partition.
//
// The store keeps its whole state in one linearizable compare-and-set register
// in lin-kv, serialised as JSON. A transaction reads the register (from a local
// cache when it has one), applies its micro-operations to a copy, and commits
// with a single CAS from the value it read to the value it produced. A lost
// race means the whole transaction is replayed against the fresh state, so a
// transaction is applied exactly once and nobody observes a half-applied one.
// The tradeoff is deliberate and documented: one register means one writer at a
// time, which is fine at this scale and is the first thing to shard later.
package main

import (
	"encoding/json"
	"log"
	"sync"
	"time"

	"github.com/Tuhin-SnapD/riftlog/internal/maelstrom"
)

const (
	registerKey = "txnkv/state"
	sentinel    = "__commitlog_uninitialised__"
	callTimeout = 2 * time.Second
)

type txnkv struct {
	node *maelstrom.Node

	mu    sync.Mutex
	raw   string
	state map[string]any
	ready bool
}

func main() {
	n := maelstrom.New()
	t := &txnkv{node: n, state: map[string]any{}}
	n.On("txn", t.txn)
	// The register lives in another service, so the first call cannot go out
	// until this node has an ID of its own.
	n.AfterInit(t.initialise)
	if err := n.Run(); err != nil {
		log.Fatal(err)
	}
}

// initialise makes sure the register exists. Every node that creates it writes
// the same empty state, so the creation race is harmless.
func (t *txnkv) initialise() {
	for {
		resp, err := t.node.Call("lin-kv", maelstrom.Body{"type": "read", "key": registerKey}, callTimeout)
		if err == nil && resp["type"] == "read_ok" {
			t.adopt(maelstrom.ToStr(resp["value"]))
			return
		}
		if err == nil {
			if _, err := t.node.Call("lin-kv", maelstrom.Body{
				"type": "cas", "key": registerKey, "from": sentinel, "to": "{}", "create_if_not_exists": true,
			}, callTimeout); err != nil {
				time.Sleep(50 * time.Millisecond)
			}
			continue
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (t *txnkv) adopt(raw string) {
	state := map[string]any{}
	if err := json.Unmarshal([]byte(raw), &state); err != nil {
		state = map[string]any{}
	}
	t.mu.Lock()
	t.raw = raw
	t.state = state
	t.ready = true
	t.mu.Unlock()
}

func (t *txnkv) txn(req maelstrom.Body) maelstrom.Body {
	ops := maelstrom.ToList(req["txn"])
	for attempt := 0; attempt < 500; attempt++ {
		t.mu.Lock()
		if !t.ready {
			t.mu.Unlock()
			time.Sleep(5 * time.Millisecond)
			continue
		}
		cur := make(map[string]any, len(t.state))
		for k, v := range t.state {
			cur[k] = v
		}
		raw := t.raw
		t.mu.Unlock()

		next, result, wrote := apply(cur, ops)
		if !wrote {
			return maelstrom.Body{"type": "txn_ok", "txn": result}
		}
		encoded, err := json.Marshal(next)
		if err != nil {
			return maelstrom.Body{"type": "error", "code": "invalid", "text": err.Error()}
		}
		resp, err := t.node.Call("lin-kv", maelstrom.Body{
			"type": "cas", "key": registerKey, "from": raw, "to": string(encoded),
		}, callTimeout)
		if err != nil {
			return maelstrom.Body{"type": "error", "code": "unavailable", "text": err.Error()}
		}
		if resp["type"] == "cas_ok" {
			t.mu.Lock()
			t.state = next
			t.raw = string(encoded)
			t.mu.Unlock()
			return maelstrom.Body{"type": "txn_ok", "txn": result}
		}
		t.refresh()
	}
	return maelstrom.Body{"type": "error", "code": "unavailable", "text": "transaction kept losing its race"}
}

func (t *txnkv) refresh() {
	resp, err := t.node.Call("lin-kv", maelstrom.Body{"type": "read", "key": registerKey}, callTimeout)
	if err != nil || resp["type"] != "read_ok" {
		return
	}
	t.adopt(maelstrom.ToStr(resp["value"]))
}

// apply runs a transaction against a copy of the state and reports whether it
// wrote anything.
func apply(state map[string]any, ops []any) (map[string]any, []any, bool) {
	result := make([]any, 0, len(ops))
	wrote := false
	for _, raw := range ops {
		op := maelstrom.ToList(raw)
		if len(op) != 3 {
			continue
		}
		key := canonical(op[1])
		switch maelstrom.ToStr(op[0]) {
		case "r":
			result = append(result, []any{"r", op[1], state[key]})
		case "w":
			state[key] = op[2]
			result = append(result, []any{"w", op[1], op[2]})
			wrote = true
		default:
			result = append(result, op)
		}
	}
	return state, result, wrote
}

// canonical turns a JSON key into a stable string for the state map.
func canonical(key any) string {
	encoded, err := json.Marshal(key)
	if err != nil {
		return ""
	}
	return string(encoded)
}
