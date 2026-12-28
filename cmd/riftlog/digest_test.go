package main

import (
	"fmt"
	"reflect"
	"testing"
)

func TestDigestTracksHolesAndHighestOffset(t *testing.T) {
	c := &commitlog{
		logs:    map[string]map[int64]any{},
		commit:  map[string]int64{},
		syncing: map[string]bool{},
	}
	for _, off := range []int64{0, 2, 5} {
		c.insert("k", off, fmt.Sprintf("m%d", off))
	}
	entry := c.digest()["k"].(map[string]any)
	if entry["hi"] != int64(5) {
		t.Fatalf("hi = %v, want 5", entry["hi"])
	}
	if got := entry["holes"].([]int64); !reflect.DeepEqual(got, []int64{1, 3, 4}) {
		t.Fatalf("holes = %v, want [1 3 4]", got)
	}
	for _, off := range []int64{1, 3, 4} {
		c.insert("k", off, nil)
	}
	entry = c.digest()["k"].(map[string]any)
	if got := entry["holes"].([]int64); len(got) != 0 {
		t.Fatalf("holes after fill = %v, want empty", got)
	}
}

func BenchmarkDigestContiguous100k(b *testing.B) {
	c := &commitlog{
		logs:    map[string]map[int64]any{},
		commit:  map[string]int64{},
		syncing: map[string]bool{},
	}
	for i := int64(0); i < 100000; i++ {
		c.insert("k", i, i)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = c.digest()
	}
}
