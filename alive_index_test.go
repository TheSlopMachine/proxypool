package proxypool

import (
	"testing"
	"time"
)

func TestAliveIndexFiltersSuspectAndBanned(t *testing.T) {
	idx := newAliveIndex()
	now := time.Now().UTC()
	idx.upsert(ProxyState{URL: "http://1.1.1.1:80", Location: "US", Latency: 30 * time.Millisecond, Score: 8, LastCheckedAt: now})
	idx.upsert(ProxyState{URL: "http://2.2.2.2:80", Suspect: true})
	idx.upsert(ProxyState{URL: "http://3.3.3.3:80", IsDead: true})
	items := idx.list(ProxyFilter{})
	if len(items) != 1 || items[0].URL != "http://1.1.1.1:80" {
		t.Fatalf("unexpected index contents: %+v", items)
	}
}

func TestAliveIndexLazySortAndFilter(t *testing.T) {
	idx := newAliveIndex()
	idx.upsert(ProxyState{URL: "slow", Latency: 90 * time.Millisecond, Score: 7})
	idx.upsert(ProxyState{URL: "fast", Latency: 20 * time.Millisecond, Score: 9})
	min := 8.0
	items := idx.list(ProxyFilter{MinScore: &min})
	if len(items) != 1 || items[0].URL != "fast" {
		t.Fatalf("unexpected filtered index: %+v", items)
	}
	if got := items[0].Score; got != 9 {
		t.Fatalf("score rounding changed: %v", got)
	}
}

func TestAliveIndexNextDeadOrderingUpdatesAndSkip(t *testing.T) {
	idx := newAliveIndex()
	now := time.Now().UTC().Truncate(time.Second)
	states := []ProxyState{
		{URL: "http://hard-zero:80", IsDead: true, FailReason: FailRefused},
		{URL: "http://hard-late:80", IsDead: true, FailReason: FailRefused, ReviveAt: now.Add(2 * time.Hour)},
		{URL: "http://hard-early:80", IsDead: true, FailReason: FailRefused, ReviveAt: now.Add(time.Minute)},
		{URL: "http://soft-zero:80", IsDead: true, FailReason: FailTimeout},
		{URL: "http://soft-late:80", IsDead: true, FailReason: FailTimeout, ReviveAt: now.Add(3 * time.Hour)},
		{URL: "http://soft-early:80", IsDead: true, FailReason: FailTimeout, ReviveAt: now.Add(5 * time.Minute)},
	}
	idx.replace(states)

	wantOrder := []string{
		"http://soft-early:80",
		"http://soft-late:80",
		"http://soft-zero:80",
		"http://hard-early:80",
		"http://hard-late:80",
		"http://hard-zero:80",
	}
	skipped := map[string]bool{}
	for step, want := range wantOrder {
		got, ok := idx.nextDead(func(url string) bool { return skipped[url] })
		if !ok || got.URL != want {
			t.Fatalf("step %d: nextDead = %q/%v, want %q", step, got.URL, ok, want)
		}
		skipped[got.URL] = true
	}
	if _, ok := idx.nextDead(func(url string) bool { return skipped[url] }); ok {
		t.Fatal("expected no dead entry when all are skipped")
	}

	// Promoting hard-late to an earlier soft failure must move it to the top.
	idx.upsert(ProxyState{URL: "http://hard-late:80", IsDead: true, FailReason: FailTimeout, ReviveAt: now.Add(time.Second), Location: "DE"})
	if got, ok := idx.nextDead(nil); !ok || got.URL != "http://hard-late:80" {
		t.Fatalf("after in-place promotion: nextDead = %q/%v, want http://hard-late:80", got.URL, ok)
	}

	// Reviving and deleting must remove entries from the dead heap.
	idx.upsert(ProxyState{URL: "http://hard-late:80", IsDead: false, LastCheckedAt: now})
	idx.delete("http://soft-early:80")
	if got, ok := idx.nextDead(nil); !ok || got.URL != "http://soft-late:80" {
		t.Fatalf("after revive and delete: nextDead = %q/%v, want http://soft-late:80", got.URL, ok)
	}
}
