package maelstrom

import (
	"strings"
	"testing"
	"time"
)

func TestInitConcurrentWithCallAndReplacesPeerList(t *testing.T) {
	var out syncBuffer
	n := NewWriter(&out)

	callErr := make(chan error, 1)
	go func() {
		_, err := n.Call("n9", Body{"type": "read"}, 5*time.Millisecond)
		callErr <- err
	}()

	first := `{"src":"n1","dest":"n1","body":{"type":"init","msg_id":1,"node_id":"n1","node_ids":["n1","n2","n3"]}}` + "\n"
	if err := n.RunReader(strings.NewReader(first)); err != nil {
		t.Fatal(err)
	}
	<-callErr
	if n.NodeID() != "n1" {
		t.Fatalf("ID = %q, want n1", n.NodeID())
	}
	if ids := n.NodeIDs(); len(ids) != 3 {
		t.Fatalf("IDs = %v, want 3 entries", ids)
	}
	if peers := n.PeerIDs(); len(peers) != 2 || peers[0] != "n2" || peers[1] != "n3" {
		t.Fatalf("Peers = %v, want [n2 n3]", peers)
	}

	second := `{"src":"n1","dest":"n1","body":{"type":"init","msg_id":2,"node_id":"n1","node_ids":["n1","n2"]}}` + "\n"
	if err := n.RunReader(strings.NewReader(second)); err != nil {
		t.Fatal(err)
	}
	if ids := n.NodeIDs(); len(ids) != 2 {
		t.Fatalf("second init appended IDs: %v", ids)
	}
	if peers := n.PeerIDs(); len(peers) != 1 || peers[0] != "n2" {
		t.Fatalf("second init appended Peers: %v", peers)
	}
}
