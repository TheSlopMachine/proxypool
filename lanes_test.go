package proxypool

import (
	"fmt"
	"testing"
	"time"
)

func TestLaneCapsForeground(t *testing.T) {
	caps := laneCaps(ModeForeground, false, 100)
	want := map[lane]int{laneForeground: 80, laneBackground: 0, laneLiveness: 15, laneRevival: 5}
	for name, expected := range want {
		if got := caps[name]; got != expected {
			t.Fatalf("%s cap = %d, want %d", name, got, expected)
		}
	}
}

func TestLaneCapsBackground(t *testing.T) {
	caps := laneCaps(ModeBackground, false, 10)
	want := map[lane]int{laneForeground: 0, laneBackground: 2, laneLiveness: 5, laneRevival: 3}
	for name, expected := range want {
		if got := caps[name]; got != expected {
			t.Fatalf("%s cap = %d, want %d", name, got, expected)
		}
	}
}

func TestLaneCapsStarvedForeground(t *testing.T) {
	caps := laneCaps(ModeForeground, true, 10)
	want := map[lane]int{laneForeground: 0, laneBackground: 0, laneLiveness: 2, laneRevival: 9}
	for name, expected := range want {
		if got := caps[name]; got != expected {
			t.Fatalf("%s cap = %d, want %d", name, got, expected)
		}
	}
}

func TestLaneCapsMinimumOne(t *testing.T) {
	caps := laneCaps(ModeForeground, false, 1)
	if caps[laneForeground] != 1 || caps[laneLiveness] != 1 || caps[laneRevival] != 1 {
		t.Fatalf("expected minimum one for active non-empty lane caps: %+v", caps)
	}
}

func TestCanBorrowRespectsDueHeaps(t *testing.T) {
	p, err := NewPool(NewMemoryCache())
	if err != nil {
		t.Fatalf("new pool: %v", err)
	}
	now := time.Now().UTC()
	p.sched.mu.Lock()
	p.sched.laneInflight = map[string]int{string(laneRevival): 10}
	heapPushUnique(&p.sched.liveHeap, p.sched.liveItems, "http://future:80", now.Add(time.Hour))
	if !p.canBorrowLocked(laneRevival, now, 10) {
		p.sched.mu.Unlock()
		t.Fatal("expected revival to borrow when liveness heap has only future items")
	}
	heapPushUnique(&p.sched.liveHeap, p.sched.liveItems, "http://due:80", now.Add(-time.Second))
	if p.canBorrowLocked(laneRevival, now, 10) {
		p.sched.mu.Unlock()
		t.Fatal("expected revival not to borrow when liveness heap has a due item")
	}
	p.sched.mu.Unlock()
}

func BenchmarkStarvedRevival32k(b *testing.B) {
	p, err := NewPool(NewMemoryCache())
	if err != nil {
		b.Fatalf("new pool: %v", err)
	}
	p.SetLimits(10, 500, 500)
	now := time.Now().UTC()
	states := make([]ProxyState, 32942)
	for i := range states {
		reason := FailTimeout
		if i%5 == 0 {
			reason = FailRefused
		}
		states[i] = ProxyState{
			URL:           fmt.Sprintf("http://198.51.%d.%d:8080", (i/250)+1, (i%250)+1),
			IsDead:        true,
			FailReason:    reason,
			ReviveAt:      now.Add(time.Duration(i+60) * time.Second),
			LastCheckedAt: now,
		}
	}
	p.index.replace(states)
	p.sched.rebuildHeaps(states, p.configSnapshot(), now)
	p.starved.Store(true)

	// Mark the top 499 soft failures as inflight to mirror a saturated 500-worker pool.
	p.sched.mu.Lock()
	for count := 0; count < 499; count++ {
		entry, ok := p.index.nextDead(func(url string) bool {
			_, busy := p.sched.inflight[url]
			return busy
		})
		if !ok {
			b.Fatal("ran out of dead entries")
		}
		p.sched.inflight[entry.URL] = struct{}{}
	}
	p.sched.laneInflight[string(laneRevival)] = 499
	p.sched.mu.Unlock()

	b.Run("pick_one_with_499_inflight", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			task, ok := p.nextLaneTask(laneRevival, now)
			if !ok {
				b.Fatal("expected starved task")
			}
			p.sched.mu.Lock()
			delete(p.sched.inflight, task.url)
			p.sched.laneInflight[string(laneRevival)]--
			p.sched.mu.Unlock()
		}
	})

	b.Run("wakeup_at_cap", func(b *testing.B) {
		p.sched.mu.Lock()
		p.sched.laneInflight[string(laneRevival)] = 500
		p.sched.mu.Unlock()
		p.limiter.SetLimit(1)
		_ = p.limiter.Acquire(b.Context())
		defer p.limiter.Release()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, ok := p.nextLaneTask(laneRevival, now); ok {
				b.Fatal("expected no task at cap")
			}
		}
	})
}
