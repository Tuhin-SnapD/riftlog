// Command riftlog is the service this repository is named for: a
// partitioned, replicated event log with a commit-offset protocol.
//
// Design in one paragraph. Offsets for a key come from a counter in the
// linearizable lin-kv service, advanced by compare-and-set, so every node
// agrees on the order of entries for a key and no offset is handed out twice.
// The log body itself lives on every node: a send is appended locally,
// acknowledged, then replicated to peers in the background, and a periodic
// anti-entropy pass compares per-key digests (highest offset plus holes) so a
// node that missed entries during a partition repairs itself once the
// partition lifts. Commit offsets are monotonic per key and stored in lin-kv,
// so any node can answer for a consumer that reconnects elsewhere.
package main

import (
	"errors"
	"fmt"
	"log"
	"sort"
	"sync"
	"time"

	"github.com/Tuhin-SnapD/riftlog/internal/maelstrom"
)

const (
	offsetPrefix  = "commitlog/offset/"
	commitPrefix  = "commitlog/commit/"
	callTimeout   = 2 * time.Second
	syncEvery     = 300 * time.Millisecond
	pollBatch     = 10
	digestHoles   = 128
	syncBatch     = 256
	syncMaxRounds = 16
)

type commitlog struct {
	node *maelstrom.Node

	mu      sync.Mutex
	logs    map[string]map[int64]any  // key -> offset -> message
	hi      map[string]int64          // key -> highest offset held
	missing map[string]map[int64]bool // key -> offsets below hi not held
	commit  map[string]int64          // key -> highest committed offset
	syncing map[string]bool
}

func main() {
	n := maelstrom.New()
	c := &commitlog{
		node:    n,
		logs:    map[string]map[int64]any{},
		hi:      map[string]int64{},
		missing: map[string]map[int64]bool{},
		commit:  map[string]int64{},
		syncing: map[string]bool{},
	}
	n.On("send", c.send)
	n.On("poll", c.poll)
	n.On("commit_offsets", c.commitOffsets)
	n.On("list_committed_offsets", c.listCommitted)
	n.On("fetch_committed_offsets", c.listCommitted)
	n.On("append", c.appendEntry)
	n.On("sync", c.syncDigest)
	go c.antiEntropy()
	if err := n.Run(); err != nil {
		log.Fatal(err)
	}
}

// send allocates the next offset for a key, appends the message locally and
// starts replicating it. It answers as soon as the offset is durable, which is
// what keeps the log available while a peer is unreachable.
func (c *commitlog) send(req maelstrom.Body) maelstrom.Body {
	key := maelstrom.ToStr(req["key"])
	off, err := c.nextOffset(key)
	if err != nil {
		return maelstrom.Body{"type": "error", "code": "unavailable", "text": "offset allocation failed: " + err.Error()}
	}
	c.insert(key, off, req["msg"])
	for _, p := range c.node.PeerIDs() {
		peer := p
		go c.replicate(peer, key, off, req["msg"])
	}
	return maelstrom.Body{"type": "send_ok", "offset": off}
}

// poll returns a contiguous run of entries per key, starting at the offset the
// client asked for. A hole stops the run rather than skipping it, so a client
// never observes an offset past an entry it has not seen.
func (c *commitlog) poll(req maelstrom.Body) maelstrom.Body {
	out := map[string]any{}
	c.mu.Lock()
	for key, raw := range maelstrom.ToMap(req["offsets"]) {
		from := maelstrom.ToInt(raw)
		log := c.logs[key]
		batch := []any{}
		for off := from; len(batch) < pollBatch; off++ {
			msg, ok := log[off]
			if !ok {
				break
			}
			batch = append(batch, []any{off, msg})
		}
		if len(batch) > 0 {
			out[key] = batch
		}
	}
	c.mu.Unlock()
	return maelstrom.Body{"type": "poll_ok", "msgs": out}
}

func (c *commitlog) commitOffsets(req maelstrom.Body) maelstrom.Body {
	for key, raw := range maelstrom.ToMap(req["offsets"]) {
		off := maelstrom.ToInt(raw)
		if err := c.advanceCommit(key, off); err != nil {
			return maelstrom.Body{"type": "error", "code": "unavailable", "text": "commit failed: " + err.Error()}
		}
	}
	return maelstrom.Body{"type": "commit_offsets_ok"}
}

func (c *commitlog) listCommitted(req maelstrom.Body) maelstrom.Body {
	out := map[string]any{}
	for _, raw := range maelstrom.ToList(req["keys"]) {
		key := maelstrom.ToStr(raw)
		if off, ok := c.cachedCommit(key); ok {
			out[key] = off
			continue
		}
		resp, err := c.node.Call("lin-kv", maelstrom.Body{"type": "read", "key": commitPrefix + key}, callTimeout)
		if err != nil || resp["type"] != "read_ok" {
			reason := fmt.Sprintf("unexpected reply %v", resp["type"])
			if err != nil {
				reason = err.Error()
			}
			return maelstrom.Body{
				"type": "error", "code": "unavailable",
				"text": "committed offset read failed for " + key + ": " + reason,
			}
		}
		out[key] = maelstrom.ToInt(resp["value"])
	}
	return maelstrom.Body{"type": "list_committed_offsets_ok", "offsets": out}
}

// appendEntry is the replication RPC: a peer hands us an entry it just wrote.
func (c *commitlog) appendEntry(req maelstrom.Body) maelstrom.Body {
	c.insert(maelstrom.ToStr(req["key"]), maelstrom.ToInt(req["offset"]), req["msg"])
	return maelstrom.Body{"type": "append_ok"}
}

// syncDigest is the anti-entropy RPC. The caller sends, per key, the highest
// offset it holds and the offsets it knows are missing below that; we answer
// with every entry it is missing.
func (c *commitlog) syncDigest(req maelstrom.Body) maelstrom.Body {
	out := map[string]any{}
	more := map[string]any{}
	complete := map[string]any{}
	c.mu.Lock()
	for key, raw := range maelstrom.ToMap(req["state"]) {
		state := maelstrom.ToMap(raw)
		hi := maelstrom.ToInt(state["hi"])
		holes := map[int64]bool{}
		for _, h := range maelstrom.ToList(state["holes"]) {
			holes[maelstrom.ToInt(h)] = true
		}
		log := c.logs[key]
		offsets := make([]int64, 0, len(log))
		for off := range log {
			if off > hi || holes[off] {
				offsets = append(offsets, off)
			}
		}
		sort.Slice(offsets, func(i, j int) bool { return offsets[i] < offsets[j] })
		if len(offsets) > syncBatch {
			offsets = offsets[:syncBatch]
			more[key] = true
			complete[key] = false
		} else {
			complete[key] = true
		}
		if len(offsets) > 0 {
			entries := make([]any, 0, len(offsets))
			for _, off := range offsets {
				entries = append(entries, []any{off, log[off]})
			}
			out[key] = entries
		}
	}
	c.mu.Unlock()
	return maelstrom.Body{"type": "sync_ok", "entries": out, "more": more, "complete": complete}
}

func (c *commitlog) insert(key string, off int64, msg any) {
	c.mu.Lock()
	log := c.logs[key]
	if log == nil {
		log = map[int64]any{}
		c.logs[key] = log
	}
	if _, exists := log[off]; exists {
		c.mu.Unlock()
		return
	}
	log[off] = msg
	if c.hi == nil {
		c.hi = map[string]int64{}
	}
	if c.missing == nil {
		c.missing = map[string]map[int64]bool{}
	}
	hi, tracked := c.hi[key]
	if !tracked {
		hi = -1
	}
	if off > hi {
		miss := c.missing[key]
		if miss == nil {
			miss = map[int64]bool{}
			c.missing[key] = miss
		}
		for x := hi + 1; x < off; x++ {
			miss[x] = true
		}
		c.hi[key] = off
	} else if miss := c.missing[key]; miss != nil {
		delete(miss, off)
	}
	c.mu.Unlock()
}

func (c *commitlog) cachedCommit(key string) (int64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	off, ok := c.commit[key]
	return off, ok
}

// nextOffset advances the per-key counter in lin-kv by compare-and-set. Offsets
// are contiguous from zero, which is what makes a hole in a replica detectable.
func (c *commitlog) nextOffset(key string) (int64, error) {
	kvKey := offsetPrefix + key
	for attempt := 0; attempt < 40; attempt++ {
		resp, err := c.node.Call("lin-kv", maelstrom.Body{"type": "read", "key": kvKey}, callTimeout)
		if err != nil {
			return 0, err
		}
		if resp["type"] == "read_ok" {
			cur := maelstrom.ToInt(resp["value"])
			next, err := c.node.Call("lin-kv", maelstrom.Body{"type": "cas", "key": kvKey, "from": cur, "to": cur + 1}, callTimeout)
			if err != nil {
				return 0, err
			}
			if next["type"] == "cas_ok" {
				return cur, nil
			}
			continue
		}
		// Key is missing: create it at zero. Every creator writes the same
		// value, so losing this race is harmless.
		if _, err := c.node.Call("lin-kv", maelstrom.Body{
			"type": "cas", "key": kvKey, "from": -1, "to": 0, "create_if_not_exists": true,
		}, callTimeout); err != nil {
			return 0, err
		}
	}
	return 0, errors.New("too much contention on the offset counter")
}

// advanceCommit raises the committed offset for a key, never lowers it.
func (c *commitlog) advanceCommit(key string, off int64) error {
	kvKey := commitPrefix + key
	for attempt := 0; attempt < 40; attempt++ {
		resp, err := c.node.Call("lin-kv", maelstrom.Body{"type": "read", "key": kvKey}, callTimeout)
		if err != nil {
			return err
		}
		if resp["type"] == "read_ok" {
			cur := maelstrom.ToInt(resp["value"])
			if cur >= off {
				c.rememberCommit(key, cur)
				return nil
			}
			next, err := c.node.Call("lin-kv", maelstrom.Body{"type": "cas", "key": kvKey, "from": cur, "to": off}, callTimeout)
			if err != nil {
				return err
			}
			if next["type"] == "cas_ok" {
				c.rememberCommit(key, off)
				return nil
			}
			continue
		}
		if _, err := c.node.Call("lin-kv", maelstrom.Body{
			"type": "cas", "key": kvKey, "from": -1, "to": off, "create_if_not_exists": true,
		}, callTimeout); err != nil {
			return err
		}
	}
	return errors.New("too much contention on the commit offset")
}

func (c *commitlog) rememberCommit(key string, off int64) {
	c.mu.Lock()
	if off > c.commit[key] {
		c.commit[key] = off
	}
	c.mu.Unlock()
}

func (c *commitlog) replicate(peer, key string, off int64, msg any) {
	body := maelstrom.Body{"type": "append", "key": key, "offset": off, "msg": msg}
	for attempt := 0; attempt < 2; attempt++ {
		if _, err := c.node.Call(peer, body, time.Second); err == nil {
			return
		}
	}
}

func (c *commitlog) antiEntropy() {
	for range time.Tick(syncEvery) {
		for _, p := range c.node.PeerIDs() {
			peer := p
			c.mu.Lock()
			if c.syncing[peer] {
				c.mu.Unlock()
				continue
			}
			c.syncing[peer] = true
			c.mu.Unlock()
			go func() {
				defer func() {
					c.mu.Lock()
					c.syncing[peer] = false
					c.mu.Unlock()
				}()
				c.doSync(peer)
			}()
		}
	}
}

func (c *commitlog) doSync(peer string) {
	for round := 0; round < syncMaxRounds; round++ {
		resp, err := c.node.Call(peer, maelstrom.Body{"type": "sync", "state": c.digest()}, callTimeout)
		if err != nil || resp["type"] != "sync_ok" {
			return
		}
		for key, raw := range maelstrom.ToMap(resp["entries"]) {
			for _, pair := range maelstrom.ToList(raw) {
				p := maelstrom.ToList(pair)
				if len(p) != 2 {
					continue
				}
				c.insert(key, maelstrom.ToInt(p[0]), p[1])
			}
		}
		if !syncMore(resp) {
			return
		}
	}
}

func syncMore(resp maelstrom.Body) bool {
	for _, raw := range maelstrom.ToMap(resp["more"]) {
		if v, ok := raw.(bool); ok && v {
			return true
		}
	}
	for _, raw := range maelstrom.ToMap(resp["complete"]) {
		if v, ok := raw.(bool); ok && !v {
			return true
		}
	}
	return false
}

// digest reports, per key, the highest offset held and the offsets missing
// below it.
func (c *commitlog) digest() map[string]any {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := map[string]any{}
	for key, log := range c.logs {
		if len(log) == 0 {
			continue
		}
		var hi int64 = -1
		if tracked, ok := c.hi[key]; ok {
			hi = tracked
		} else {
			// Fallback for a commitlog populated without insert (tests).
			for off := range log {
				if off > hi {
					hi = off
				}
			}
		}
		holes := []int64{}
		for off := range c.missing[key] {
			if off <= hi {
				holes = append(holes, off)
			}
		}
		sort.Slice(holes, func(i, j int) bool { return holes[i] < holes[j] })
		if len(holes) > digestHoles {
			holes = holes[:digestHoles]
		}
		out[key] = map[string]any{"hi": hi, "holes": holes}
	}
	return out
}
