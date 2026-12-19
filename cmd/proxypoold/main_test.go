package main

import (
	"fmt"
	"testing"
	"time"
)

func TestLimitedRegistryPrunesOnWriteAndCapsSize(t *testing.T) {
	reg := newLimitedRegistry(time.Hour, 5)
	base := time.Now()
	reg.Mark("http://old.example:8080", base.Add(-2*time.Hour))
	for i := range 10 {
		reg.Mark(fmt.Sprintf("http://p-%d.example:8080", i), base.Add(time.Duration(i)*time.Second))
	}
	reg.mu.Lock()
	_, oldPresent := reg.entries["http://old.example:8080"]
	size := len(reg.entries)
	reg.mu.Unlock()
	if oldPresent {
		t.Fatal("expired entry must be pruned on write without polling Count")
	}
	if size != 5 {
		t.Fatalf("registry size = %d, want 5", size)
	}
	if got := reg.Count(base.Add(2 * time.Hour)); got != 0 {
		t.Fatalf("Count after TTL = %d, want 0", got)
	}
}
