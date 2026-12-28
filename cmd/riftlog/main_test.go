package main

import (
	"io"
	"strings"
	"testing"

	"github.com/Tuhin-SnapD/riftlog/internal/maelstrom"
)

func TestListCommittedReportsErrorWhenReadFails(t *testing.T) {
	n := maelstrom.NewWriter(io.Discard)
	n.ID = "n1"
	c := &commitlog{
		node:   n,
		logs:   map[string]map[int64]any{},
		commit: map[string]int64{},
	}

	resp := c.listCommitted(maelstrom.Body{"keys": []any{"k"}})
	if resp["type"] != "error" || resp["code"] != "unavailable" {
		t.Fatalf("response = %v, want error/unavailable", resp)
	}
	if text := maelstrom.ToStr(resp["text"]); !strings.Contains(text, "k") || !strings.Contains(text, "timeout") {
		t.Fatalf("error text = %q, want key and timeout detail", text)
	}
}
