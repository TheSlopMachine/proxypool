package proxypool

import (
	"fmt"
	"testing"
	"time"
)

func TestAliveIndexSnapshotShrinksAfterMassDelete(t *testing.T) {
	idx := newAliveIndex()
	now := time.Now().UTC()
	const total = 256
	for i := range total {
		idx.upsert(ProxyState{
			URL:           fmt.Sprintf("http://203.0.113.%d:8080", i+1),
			Latency:       time.Duration(i+1) * time.Millisecond,
			LastCheckedAt: now,
		})
	}
	_ = idx.list(ProxyFilter{})
	idx.mu.Lock()
	peakCap := cap(idx.cached)
	idx.mu.Unlock()
	if peakCap < total {
		t.Fatalf("snapshot cap = %d, want at least %d", peakCap, total)
	}

	for i := range total - 4 {
		idx.delete(fmt.Sprintf("http://203.0.113.%d:8080", i+1))
	}
	items := idx.list(ProxyFilter{})
	if len(items) != 4 {
		t.Fatalf("listed %d proxies after mass delete, want 4", len(items))
	}
	idx.mu.Lock()
	shrunkCap := cap(idx.cached)
	tailDirty := false
	for i := len(idx.cached); i < cap(idx.cached); i++ {
		if idx.cached[:cap(idx.cached)][i].URL != "" {
			tailDirty = true
			break
		}
	}
	idx.mu.Unlock()
	if shrunkCap >= peakCap {
		t.Fatalf("snapshot cap stayed at %d after shrink, peak was %d", shrunkCap, peakCap)
	}
	if tailDirty {
		t.Fatal("unused snapshot tail still holds removed proxy strings")
	}

	for i := total - 4; i < total; i++ {
		idx.delete(fmt.Sprintf("http://203.0.113.%d:8080", i+1))
	}
	if listed := idx.list(ProxyFilter{}); len(listed) != 0 {
		t.Fatalf("listed %d proxies after deleting the last alive entries", len(listed))
	}
	idx.mu.Lock()
	cached := idx.cached
	idx.mu.Unlock()
	if cached != nil {
		t.Fatalf("cached snapshot must be nil after the last alive entries leave, len=%d cap=%d", len(cached), cap(cached))
	}
}

func TestSourceGCMassDeleteEmptiesListAndCache(t *testing.T) {
	p, err := NewPool(NewMemoryCache())
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	old := now.Add(-200 * time.Hour)
	const total = 128
	for i := range total {
		url := fmt.Sprintf("http://203.0.113.%d:8080", i+1)
		p.cache.Set(ProxyState{
			URL:              url,
			IP:               "203.0.113.1",
			Port:             8080,
			IsDead:           true,
			LastCheckedAt:    old,
			LastSeenInSource: old,
			ReviveAt:         now.Add(time.Hour),
		})
	}
	if got := len(p.cache.All()); got != total {
		t.Fatalf("cache size before GC = %d, want %d", got, total)
	}
	p.Refresh()
	if listed := p.ListProxies(ProxyFilter{}); len(listed) != 0 {
		t.Fatalf("ListProxies after source GC = %d, want 0", len(listed))
	}
	if got := len(p.cache.All()); got != 0 {
		t.Fatalf("cache size after source GC = %d, want 0", got)
	}
}

func TestListProxiesResyncsAfterExternalDelete(t *testing.T) {
	cache := NewMemoryCache()
	now := time.Now().UTC()
	url := "http://203.0.113.10:8080"
	cache.Set(ProxyState{URL: url, IP: "203.0.113.10", Port: 8080, Location: "US", LastCheckedAt: now})
	p, err := NewPool(cache)
	if err != nil {
		t.Fatal(err)
	}
	if listed := p.ListProxies(ProxyFilter{}); len(listed) != 1 {
		t.Fatalf("ListProxies before external delete = %d, want 1", len(listed))
	}
	cache.Delete(url)
	listed := p.ListProxies(ProxyFilter{})
	if len(listed) != 0 {
		t.Fatalf("ListProxies after external delete = %+v, want empty", listed)
	}
	if _, ok := cache.Get(url); ok {
		t.Fatal("original handle delete must remove the cache entry")
	}
}

func TestPoolDeleteAndClearUpdateIndex(t *testing.T) {
	p, err := NewPool(NewMemoryCache())
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	p.cache.Set(ProxyState{URL: "http://203.0.113.11:8080", LastCheckedAt: now})
	p.cache.Set(ProxyState{URL: "http://203.0.113.12:8080", LastCheckedAt: now})
	p.Delete("http://203.0.113.11:8080")
	listed := p.ListProxies(ProxyFilter{})
	if len(listed) != 1 || listed[0].URL != "http://203.0.113.12:8080" {
		t.Fatalf("after pool Delete: %+v", listed)
	}
	p.Clear()
	if listed := p.ListProxies(ProxyFilter{}); len(listed) != 0 {
		t.Fatalf("ListProxies after pool Clear = %d, want 0", len(listed))
	}
	if got := len(p.cache.All()); got != 0 {
		t.Fatalf("cache size after pool Clear = %d, want 0", got)
	}
}

func TestCandidateQueueHonorsCap(t *testing.T) {
	p, err := NewPool(NewMemoryCache())
	if err != nil {
		t.Fatal(err)
	}
	p.config.MaxCandidates = 2
	p.RegisterProxySource(stubPoolSource{
		name: "feed",
		urls: []string{
			"http://203.0.113.21:8080",
			"http://203.0.113.22:8080",
			"http://203.0.113.23:8080",
			"http://203.0.113.24:8080",
		},
	})
	p.ingestOnce(time.Now().UTC())
	p.sched.mu.Lock()
	queued := len(p.sched.queued)
	p.sched.mu.Unlock()
	if queued != 2 {
		t.Fatalf("queued candidates = %d, want cap 2", queued)
	}
}

func TestIngestSkipsNewCandidatesWhenNetDown(t *testing.T) {
	p, err := NewPool(NewMemoryCache())
	if err != nil {
		t.Fatal(err)
	}
	p.netHealth.snapshot.Store(&NetSnapshot{State: NetDown, UpdatedAt: time.Now().UTC()})
	p.RegisterProxySource(stubPoolSource{name: "feed", urls: []string{"http://203.0.113.30:8080"}})
	p.ingestOnce(time.Now().UTC())
	p.sched.mu.Lock()
	queued := len(p.sched.queued)
	p.sched.mu.Unlock()
	if queued != 0 {
		t.Fatalf("queued candidates while net down = %d, want 0", queued)
	}
}

func TestRegisterProxySourceIgnoresDuplicateName(t *testing.T) {
	p, err := NewPool(NewMemoryCache())
	if err != nil {
		t.Fatal(err)
	}
	p.RegisterProxySource(stubPoolSource{name: "feed", urls: []string{"http://203.0.113.40:8080"}})
	p.RegisterProxySource(stubPoolSource{name: "feed", urls: []string{"http://203.0.113.41:8080"}})
	p.mu.RLock()
	count := len(p.sources)
	p.mu.RUnlock()
	if count != 1 {
		t.Fatalf("registered sources = %d, want 1", count)
	}
	p.UnregisterProxySource("feed")
	p.mu.RLock()
	count = len(p.sources)
	p.mu.RUnlock()
	if count != 0 {
		t.Fatalf("registered sources after unregister = %d, want 0", count)
	}
	p.RegisterProxySource(stubPoolSource{name: "feed", urls: []string{"http://203.0.113.42:8080"}})
	p.ingestOnce(time.Now().UTC())
	p.sched.mu.Lock()
	_, queued := p.sched.queued["http://203.0.113.42:8080"]
	p.sched.mu.Unlock()
	if !queued {
		t.Fatal("replacement source must ingest after unregister")
	}
}
