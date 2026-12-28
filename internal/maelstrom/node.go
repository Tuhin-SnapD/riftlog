// Package maelstrom is the node runtime shared by every service in this
// repository: newline-delimited JSON on stdin/stdout, request/response
// correlation, and one goroutine per inbound request.
package maelstrom

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"sync"
	"time"
)

// Body is one Maelstrom message body.
type Body map[string]any

type wire struct {
	Src  string `json:"src"`
	Dest string `json:"dest"`
	Body Body   `json:"body"`
}

// Handler answers one request body. A nil reply means "send nothing back".
type Handler func(req Body) Body

// Node is a running Maelstrom node.
type Node struct {
	ID    string
	IDs   []string
	Peers []string

	mu        sync.Mutex
	nextMsg   int
	pending   map[int]chan Body
	handlers  map[string]Handler
	afterInit []func()

	writeMu sync.Mutex
	out     *bufio.Writer
}

// ErrTimeout means an RPC got no reply in time.
var ErrTimeout = errors.New("rpc timeout")

// ErrNotInitialised means the node tried to send before it had an ID, which
// the harness rejects: a message has to say who it came from.
var ErrNotInitialised = errors.New("node has no id yet")

// New returns a node with no handlers, ready to write replies at any time
// (background goroutines may start sending before Run is called).
func New() *Node { return NewWriter(os.Stdout) }

// NewWriter returns a node that writes its messages to w. Run uses stdout;
// tests use a buffer so they can read what the node actually put on the wire.
func NewWriter(w io.Writer) *Node {
	return &Node{
		pending:  map[int]chan Body{},
		handlers: map[string]Handler{},
		out:      bufio.NewWriterSize(w, 1<<16),
	}
}

// NodeID returns the node's id after init, safe to read concurrently.
func (n *Node) NodeID() string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.ID
}

// NodeIDs returns a copy of all node ids from init.
func (n *Node) NodeIDs() []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return append([]string(nil), n.IDs...)
}

// PeerIDs returns a copy of the peer ids from init.
func (n *Node) PeerIDs() []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return append([]string(nil), n.Peers...)
}

// On registers a handler for a message type.
func (n *Node) On(typ string, h Handler) { n.handlers[typ] = h }

// AfterInit registers work to run once the node knows its own ID. Anything that
// talks to another service before that sends a message with no source, which the
// harness rejects, so background work belongs here rather than in main.
func (n *Node) AfterInit(f func()) {
	n.mu.Lock()
	n.afterInit = append(n.afterInit, f)
	n.mu.Unlock()
}

func (n *Node) nextID() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.nextMsg++
	return n.nextMsg
}

func (n *Node) send(m wire) error {
	if n.NodeID() == "" {
		return ErrNotInitialised
	}
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	n.writeMu.Lock()
	defer n.writeMu.Unlock()
	if _, err := n.out.Write(b); err != nil {
		return err
	}
	if err := n.out.WriteByte('\n'); err != nil {
		return err
	}
	return n.out.Flush()
}

// Reply answers req at dest, carrying in_reply_to.
func (n *Node) Reply(dest string, req Body, resp Body) error {
	if id, ok := req["msg_id"]; ok {
		resp["in_reply_to"] = id
	}
	return n.send(wire{Src: n.NodeID(), Dest: dest, Body: resp})
}

// Send fires an RPC and does not wait for the reply.
func (n *Node) Send(dest string, body Body) error {
	body["msg_id"] = n.nextID()
	return n.send(wire{Src: n.NodeID(), Dest: dest, Body: body})
}

// Call sends an RPC and waits for its reply, or fails after timeout.
func (n *Node) Call(dest string, body Body, timeout time.Duration) (Body, error) {
	id := n.nextID()
	ch := make(chan Body, 1)
	n.mu.Lock()
	n.pending[id] = ch
	n.mu.Unlock()
	body["msg_id"] = id
	if err := n.send(wire{Src: n.NodeID(), Dest: dest, Body: body}); err != nil {
		n.forget(id)
		return nil, err
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case resp := <-ch:
		return resp, nil
	case <-timer.C:
		n.forget(id)
		return nil, ErrTimeout
	}
}

func (n *Node) forget(id int) {
	n.mu.Lock()
	delete(n.pending, id)
	n.mu.Unlock()
}

func (n *Node) deliver(resp Body) bool {
	irt, ok := resp["in_reply_to"]
	if !ok {
		return false
	}
	id := int(ToInt(irt))
	n.mu.Lock()
	ch, ok := n.pending[id]
	if ok {
		delete(n.pending, id)
	}
	n.mu.Unlock()
	if !ok {
		return false
	}
	select {
	case ch <- resp:
	default:
	}
	return true
}

// Run reads stdin until EOF, dispatching every message it sees.
func (n *Node) Run() error { return n.RunReader(os.Stdin) }

// RunReader reads newline-delimited JSON from r until EOF, dispatching every
// message it sees. Run is this with stdin; tests pass their own reader.
func (n *Node) RunReader(r io.Reader) error {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 1<<20), 1<<26)
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		var m wire
		if err := json.Unmarshal(line, &m); err != nil || m.Body == nil {
			continue
		}
		if m.Body["type"] == "init" {
			n.init(m)
			continue
		}
		if n.deliver(m.Body) {
			continue
		}
		typ, _ := m.Body["type"].(string)
		h, ok := n.handlers[typ]
		if !ok {
			if _, has := m.Body["msg_id"]; has {
				_ = n.Reply(m.Src, m.Body, Body{"type": "error", "code": "not_supported", "text": "no handler for " + typ})
			}
			continue
		}
		req, src := m.Body, m.Src
		go func() {
			if resp := h(req); resp != nil {
				_ = n.Reply(src, req, resp)
			}
		}()
	}
	return sc.Err()
}

func (n *Node) init(m wire) {
	n.mu.Lock()
	if id, ok := m.Body["node_id"].(string); ok {
		n.ID = id
	}
	if ids, ok := m.Body["node_ids"].([]any); ok {
		n.IDs = make([]string, 0, len(ids))
		for _, v := range ids {
			if s, ok := v.(string); ok {
				n.IDs = append(n.IDs, s)
			}
		}
	}
	n.Peers = make([]string, 0, len(n.IDs))
	for _, id := range n.IDs {
		if id != n.ID {
			n.Peers = append(n.Peers, id)
		}
	}
	n.mu.Unlock()
	_ = n.Reply(m.Src, m.Body, Body{"type": "init_ok"})
	n.mu.Lock()
	hooks := append([]func(){}, n.afterInit...)
	n.mu.Unlock()
	for _, hook := range hooks {
		go hook()
	}
}

// ToInt coerces a decoded JSON number to int64.
func ToInt(v any) int64 {
	switch x := v.(type) {
	case float64:
		return int64(x)
	case int64:
		return x
	case int:
		return int64(x)
	case json.Number:
		i, _ := x.Int64()
		return i
	}
	return 0
}

// ToStr coerces a decoded JSON string to string.
func ToStr(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	return ""
}

// ToMap coerces a decoded JSON object to map[string]any.
func ToMap(v any) map[string]any {
	if m, ok := v.(map[string]any); ok {
		return m
	}
	return nil
}

// ToList coerces a decoded JSON array to []any.
func ToList(v any) []any {
	if l, ok := v.([]any); ok {
		return l
	}
	return nil
}
