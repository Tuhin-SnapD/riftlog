package maelstrom

import (
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
)

// syncBuffer is a writer a test can read while the node is still writing.
type syncBuffer struct {
	mu  sync.Mutex
	buf strings.Builder
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

// lines returns every complete message the node has written so far.
func (b *syncBuffer) lines() []wire {
	b.mu.Lock()
	raw := b.buf.String()
	b.mu.Unlock()
	var out []wire
	for _, line := range strings.Split(strings.TrimSpace(raw), "\n") {
		if line == "" {
			continue
		}
		var m wire
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			continue
		}
		out = append(out, m)
	}
	return out
}

// waitLines blocks until the node has written at least n messages.
func waitLines(t *testing.T, b *syncBuffer, n int) []wire {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if msgs := b.lines(); len(msgs) >= n {
			return msgs
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d messages, got %d", n, len(b.lines()))
	return nil
}

// waitPending blocks until the node has n outstanding RPCs and returns their ids.
func waitPending(t *testing.T, n *Node, want int) []int {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		n.mu.Lock()
		ids := make([]int, 0, len(n.pending))
		for id := range n.pending {
			ids = append(ids, id)
		}
		n.mu.Unlock()
		if len(ids) == want {
			return ids
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d pending RPCs", want)
	return nil
}

func TestReplyCarriesInReplyTo(t *testing.T) {
	var out syncBuffer
	n := NewWriter(&out)
	n.ID = "n1"

	if err := n.Reply("c1", Body{"msg_id": float64(7), "type": "echo"}, Body{"type": "echo_ok"}); err != nil {
		t.Fatalf("Reply: %v", err)
	}
	msgs := out.lines()
	if len(msgs) != 1 {
		t.Fatalf("wrote %d messages, want 1", len(msgs))
	}
	m := msgs[0]
	if m.Src != "n1" || m.Dest != "c1" {
		t.Errorf("src/dest = %q/%q, want n1/c1", m.Src, m.Dest)
	}
	if got := ToInt(m.Body["in_reply_to"]); got != 7 {
		t.Errorf("in_reply_to = %d, want 7", got)
	}
	if m.Body["type"] != "echo_ok" {
		t.Errorf("type = %v, want echo_ok", m.Body["type"])
	}
}

func TestReplyWithoutMessageIDHasNoInReplyTo(t *testing.T) {
	var out syncBuffer
	n := NewWriter(&out)
	n.ID = "n1"
	if err := n.Reply("c1", Body{"type": "init_ok"}, Body{"type": "init_ok"}); err != nil {
		t.Fatalf("Reply: %v", err)
	}
	if _, ok := out.lines()[0].Body["in_reply_to"]; ok {
		t.Error("in_reply_to set on a request that carried no msg_id")
	}
}

func TestSendAllocatesMessageIDs(t *testing.T) {
	var out syncBuffer
	n := NewWriter(&out)
	n.ID = "n1"
	for i := 0; i < 3; i++ {
		if err := n.Send("n2", Body{"type": "read"}); err != nil {
			t.Fatalf("Send: %v", err)
		}
	}
	msgs := out.lines()
	if len(msgs) != 3 {
		t.Fatalf("wrote %d messages, want 3", len(msgs))
	}
	for i, m := range msgs {
		if got := ToInt(m.Body["msg_id"]); got != int64(i+1) {
			t.Errorf("message %d has msg_id %d, want %d", i, got, i+1)
		}
		if _, ok := m.Body["in_reply_to"]; ok {
			t.Errorf("message %d carries in_reply_to", i)
		}
	}
}

func TestCallReturnsTheMatchingReply(t *testing.T) {
	var out syncBuffer
	n := NewWriter(&out)
	n.ID = "n1"

	type result struct {
		body Body
		err  error
	}
	done := make(chan result, 1)
	go func() {
		body, err := n.Call("n2", Body{"type": "read"}, 2*time.Second)
		done <- result{body, err}
	}()

	ids := waitPending(t, n, 1)
	if !n.deliver(Body{"type": "read_ok", "value": "v", "in_reply_to": float64(ids[0])}) {
		t.Fatal("deliver returned false for a pending reply")
	}

	select {
	case r := <-done:
		if r.err != nil {
			t.Fatalf("Call: %v", r.err)
		}
		if r.body["value"] != "v" {
			t.Errorf("value = %v, want v", r.body["value"])
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Call did not return")
	}
}

func TestCallTimesOutAndForgets(t *testing.T) {
	n := NewWriter(&discard{})
	n.ID = "n1"
	start := time.Now()
	_, err := n.Call("n2", Body{"type": "read"}, 40*time.Millisecond)
	if !errors.Is(err, ErrTimeout) {
		t.Fatalf("err = %v, want ErrTimeout", err)
	}
	if elapsed := time.Since(start); elapsed < 40*time.Millisecond {
		t.Errorf("returned after %v, before the timeout", elapsed)
	}
	n.mu.Lock()
	left := len(n.pending)
	n.mu.Unlock()
	if left != 0 {
		t.Errorf("%d RPCs still pending after a timeout, want 0", left)
	}
}

func TestDeliverIgnoresUnknownAndUnrelatedReplies(t *testing.T) {
	n := NewWriter(&discard{})
	n.ID = "n1"
	if n.deliver(Body{"in_reply_to": float64(42), "type": "read_ok"}) {
		t.Error("deliver accepted a reply nobody is waiting for")
	}
	if n.deliver(Body{"type": "read_ok"}) {
		t.Error("deliver accepted a message with no in_reply_to")
	}
}

func TestRunReaderHandlesInitAndDispatches(t *testing.T) {
	var out syncBuffer
	n := NewWriter(&out)
	handled := make(chan Body, 1)
	n.On("echo", func(req Body) Body {
		handled <- req
		return Body{"type": "echo_ok", "echo": req["echo"]}
	})

	in := strings.Join([]string{
		`{"src":"c1","dest":"n1","body":{"type":"init","msg_id":1,"node_id":"n1","node_ids":["n1","n2","n3"]}}`,
		`{"src":"c1","dest":"n1","body":{"type":"echo","msg_id":2,"echo":"hi"}}`,
	}, "\n") + "\n"
	if err := n.RunReader(strings.NewReader(in)); err != nil {
		t.Fatalf("RunReader: %v", err)
	}

	select {
	case req := <-handled:
		if req["echo"] != "hi" {
			t.Errorf("handler got echo = %v, want hi", req["echo"])
		}
	case <-time.After(2 * time.Second):
		t.Fatal("echo handler was never called")
	}

	if n.NodeID() != "n1" {
		t.Errorf("ID = %q, want n1", n.NodeID())
	}
	if peers := n.PeerIDs(); len(peers) != 2 || peers[0] != "n2" || peers[1] != "n3" {
		t.Errorf("Peers = %v, want [n2 n3]", peers)
	}

	msgs := waitLines(t, &out, 2)
	byType := map[string]wire{}
	for _, m := range msgs {
		typ, _ := m.Body["type"].(string)
		byType[typ] = m
	}
	if _, ok := byType["init_ok"]; !ok {
		t.Errorf("no init_ok in %v", msgs)
	}
	echo, ok := byType["echo_ok"]
	if !ok {
		t.Fatalf("no echo_ok in %v", msgs)
	}
	if echo.Body["echo"] != "hi" {
		t.Errorf("echo_ok carries echo = %v, want hi", echo.Body["echo"])
	}
	if got := ToInt(echo.Body["in_reply_to"]); got != 2 {
		t.Errorf("echo_ok in_reply_to = %d, want 2", got)
	}
}

func TestRunReaderRejectsUnhandledType(t *testing.T) {
	var out syncBuffer
	n := NewWriter(&out)
	n.ID = "n1"
	in := `{"src":"c1","dest":"n1","body":{"type":"nope","msg_id":9}}` + "\n"
	if err := n.RunReader(strings.NewReader(in)); err != nil {
		t.Fatalf("RunReader: %v", err)
	}
	msgs := waitLines(t, &out, 1)
	if msgs[0].Body["type"] != "error" {
		t.Errorf("type = %v, want error", msgs[0].Body["type"])
	}
	if msgs[0].Body["code"] != "not_supported" {
		t.Errorf("code = %v, want not_supported", msgs[0].Body["code"])
	}
	if got := ToInt(msgs[0].Body["in_reply_to"]); got != 9 {
		t.Errorf("in_reply_to = %d, want 9", got)
	}
}

func TestRunReaderSkipsMalformedLines(t *testing.T) {
	var out syncBuffer
	n := NewWriter(&out)
	n.ID = "n1"
	n.On("echo", func(req Body) Body { return Body{"type": "echo_ok"} })
	in := strings.Join([]string{
		``,
		`not json at all`,
		`{"src":"c1","dest":"n1","body":null}`,
		`{"src":"c1","dest":"n1","body":{"type":"echo","msg_id":1}}`,
	}, "\n") + "\n"
	if err := n.RunReader(strings.NewReader(in)); err != nil {
		t.Fatalf("RunReader: %v", err)
	}
	msgs := waitLines(t, &out, 1)
	if len(msgs) != 1 || msgs[0].Body["type"] != "echo_ok" {
		t.Errorf("messages = %v, want exactly one echo_ok", msgs)
	}
}

func TestSendingBeforeInitIsRefused(t *testing.T) {
	var out syncBuffer
	n := NewWriter(&out)

	if err := n.Send("n2", Body{"type": "read"}); !errors.Is(err, ErrNotInitialised) {
		t.Fatalf("Send before init: err = %v, want ErrNotInitialised", err)
	}
	if msgs := out.lines(); len(msgs) != 0 {
		t.Errorf("wrote %d messages before init, want 0", len(msgs))
	}
}

func TestAfterInitHooksSeeTheNodeID(t *testing.T) {
	var out syncBuffer
	n := NewWriter(&out)
	seen := make(chan string, 1)
	n.AfterInit(func() { seen <- n.NodeID() })

	in := `{"src":"c1","dest":"n1","body":{"type":"init","msg_id":1,"node_id":"n1","node_ids":["n1","n2"]}}` + "\n"
	if err := n.RunReader(strings.NewReader(in)); err != nil {
		t.Fatalf("RunReader: %v", err)
	}

	select {
	case id := <-seen:
		if id != "n1" {
			t.Errorf("hook saw ID %q, want n1", id)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("AfterInit hook never ran")
	}
}

// discard is an io.Writer that throws its input away.
type discard struct{}

func (discard) Write(p []byte) (int, error) { return len(p), nil }
