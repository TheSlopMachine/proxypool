package proxypool

import (
	"context"
	"sort"
	"time"
)

type lane string

const (
	laneForeground lane = "foreground"
	laneBackground lane = "background"
	laneLiveness   lane = "liveness"
	laneRevival    lane = "revival"
)

func laneCaps(mode Mode, starved bool, limit int) map[lane]int {
	if limit < 1 {
		limit = 1
	}
	caps := map[lane]int{
		laneForeground: 0,
		laneBackground: 0,
		laneLiveness:   0,
		laneRevival:    0,
	}
	if starved && mode == ModeForeground {
		caps[laneLiveness] = laneCap(0.15, limit, true)
		caps[laneRevival] = laneCap(0.85, limit, true)
		return caps
	}
	switch mode {
	case ModeBackground:
		caps[laneBackground] = laneCap(0.20, limit, true)
		caps[laneLiveness] = laneCap(0.50, limit, true)
		caps[laneRevival] = laneCap(0.30, limit, true)
	default:
		caps[laneForeground] = laneCap(0.80, limit, true)
		caps[laneLiveness] = laneCap(0.15, limit, true)
		caps[laneRevival] = laneCap(0.05, limit, true)
	}
	return caps
}

// laneCapsFor adjusts the mode profile for demand pressure. A hot demand
// switches to a foreground profile with a larger revival share, because known
// banned proxies of the demanded country are the cheapest source of a match.
// A boost above 1 scales the background candidate share while a country target
// is being refilled.
func laneCapsFor(mode Mode, starved, hot bool, limit, boost int) map[lane]int {
	caps := laneCaps(mode, starved, limit)
	if starved && mode == ModeForeground {
		return caps
	}
	if hot {
		caps[laneForeground] = laneCap(0.65, limit, true)
		caps[laneBackground] = 0
		caps[laneLiveness] = laneCap(0.15, limit, true)
		caps[laneRevival] = laneCap(0.20, limit, true)
		return caps
	}
	if mode == ModeBackground && boost > 1 {
		caps[laneBackground] = laneCap(min(0.80, 0.20*float64(boost)), limit, true)
		caps[laneLiveness] = laneCap(0.15, limit, true)
		caps[laneRevival] = laneCap(0.05, limit, true)
	}
	return caps
}

func laneCap(fraction float64, limit int, minimumOne bool) int {
	cap := int(float64(limit) * fraction)
	if float64(cap) < float64(limit)*fraction {
		cap++
	}
	if minimumOne && cap < 1 {
		cap = 1
	}
	if cap > limit {
		cap = limit
	}
	return cap
}

func (p *ProxyPool) foregroundLaneLoop() {
	defer p.sched.wg.Done()
	p.laneLoop(laneForeground)
}

func (p *ProxyPool) backgroundLaneLoop() {
	defer p.sched.wg.Done()
	p.laneLoop(laneBackground)
}

func (p *ProxyPool) livenessLaneLoop() {
	defer p.sched.wg.Done()
	p.laneLoop(laneLiveness)
}

func (p *ProxyPool) revivalLaneLoop() {
	defer p.sched.wg.Done()
	p.laneLoop(laneRevival)
}

func (p *ProxyPool) laneLoop(name lane) {
	var nextBackgroundStart time.Time
	for {
		if p.contextDone() {
			return
		}
		need := p.demandNeed(time.Now().UTC())
		mode := p.laneMode(need)
		if (name == laneForeground && mode != ModeForeground) || (name == laneBackground && mode != ModeBackground) {
			if !p.waitForWake(250 * time.Millisecond) {
				return
			}
			continue
		}
		if p.NetHealth().State == NetDown {
			if !p.waitNetUsableForLane() {
				return
			}
			continue
		}

		if name == laneBackground {
			limit := p.limiter.Limit()
			rate := max(1, limit*20/100/5) * p.replenishBoost(need, mode)
			interval := time.Second / time.Duration(rate)
			if !nextBackgroundStart.IsZero() {
				remaining := time.Until(nextBackgroundStart)
				if remaining > 0 {
					if !p.waitForWake(remaining) {
						return
					}
					continue
				}
			}
			nextBackgroundStart = time.Now().Add(interval)
		}

		task, ok := p.nextLaneTask(name, time.Now().UTC())
		if !ok {
			if !p.waitForWake(250 * time.Millisecond) {
				return
			}
			continue
		}
		if !p.waitNetUsableForLane() {
			p.requeueTask(task, time.Now().UTC().Add(30*time.Second))
			return
		}
		p.sched.mu.Lock()
		ctx := p.sched.ctx
		p.sched.mu.Unlock()
		if ctx == nil {
			p.requeueTask(task, time.Now().UTC().Add(30*time.Second))
			return
		}
		if err := p.limiter.Acquire(ctx); err != nil {
			p.requeueTask(task, time.Now().UTC().Add(30*time.Second))
			return
		}
		if p.NetHealth().State == NetDown {
			p.limiter.Release()
			p.requeueTask(task, time.Now().UTC().Add(30*time.Second))
			continue
		}
		p.sched.wg.Add(1)
		go func(ctx context.Context, task scheduledTask) {
			defer p.sched.wg.Done()
			defer p.limiter.Release()
			p.runCheckHeld(ctx, task)
		}(ctx, task)
	}
}

func (p *ProxyPool) contextDone() bool {
	p.sched.mu.Lock()
	ctx := p.sched.ctx
	p.sched.mu.Unlock()
	if ctx == nil {
		return false
	}
	select {
	case <-ctx.Done():
		return true
	default:
		return false
	}
}

func (p *ProxyPool) waitForWake(d time.Duration) bool {
	p.sched.mu.Lock()
	ctx := p.sched.ctx
	wake := p.sched.wake
	p.sched.mu.Unlock()
	if ctx == nil {
		return true
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-wake:
		return true
	case <-ctx.Done():
		return false
	}
}

func (p *ProxyPool) waitNetUsable(ctx context.Context) bool {
	for {
		if p.NetHealth().State != NetDown {
			return true
		}
		timer := time.NewTimer(time.Second)
		select {
		case <-timer.C:
		case <-ctx.Done():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			return false
		}
	}
}

func (p *ProxyPool) waitNetUsableForLane() bool {
	p.sched.mu.Lock()
	ctx := p.sched.ctx
	p.sched.mu.Unlock()
	if ctx == nil {
		return false
	}
	return p.waitNetUsable(ctx)
}

func (p *ProxyPool) nextLaneTask(name lane, now time.Time) (scheduledTask, bool) {
	need := p.demandNeed(now)
	mode := p.laneMode(need)
	starved := p.Starved()
	caps := laneCapsFor(mode, starved, need.Hot, p.limiter.Limit(), p.replenishBoost(need, mode))
	cache := p.cacheSnapshot()
	cfg := p.configSnapshot()
	var deadCandidates []deadEntry
	if name == laneRevival && starved {
		deadCandidates = p.index.allDead()
	}
	p.sched.mu.Lock()
	defer p.sched.mu.Unlock()
	if p.sched.laneInflight[string(name)] >= caps[name] && !p.canBorrowLocked(name, now, caps[name]) {
		return scheduledTask{}, false
	}

	switch name {
	case laneForeground, laneBackground:
		if item, ok := p.sched.popCandidateLocked(need.Countries); ok {
			p.sched.inflight[item.URL] = struct{}{}
			p.sched.laneInflight[string(name)]++
			return scheduledTask{url: item.URL, source: item.Source, lane: string(name)}, true
		}

	case laneLiveness:
		for p.sched.liveHeap.Len() > 0 {
			item := p.sched.liveHeap[0]
			if item.DueAt.After(now) {
				break
			}
			item = p.sched.liveHeap.popDueTracked(now, p.sched.liveItems)
			state, ok := cache.Get(item.URL)
			if !ok {
				p.index.delete(item.URL)
				continue
			}
			if state.IsDead {
				p.sched.scheduleReviveLocked(state)
				continue
			}
			expected := nextLiveDue(state, cfg)
			if !state.Suspect && !sameDue(item.DueAt, expected) {
				continue
			}
			if _, ok := p.sched.inflight[item.URL]; ok {
				continue
			}
			p.sched.inflight[item.URL] = struct{}{}
			p.sched.laneInflight[string(name)]++
			return scheduledTask{url: item.URL, lane: string(name)}, true
		}
	case laneRevival:
		for len(p.sched.forcedQ) > 0 {
			url, ok := p.sched.popForcedLocked()
			if !ok {
				break
			}
			state, ok := cache.Get(url)
			if !ok || !state.IsDead {
				continue
			}
			if _, ok := p.sched.inflight[url]; ok {
				continue
			}
			p.sched.inflight[url] = struct{}{}
			p.sched.laneInflight[string(name)]++
			return scheduledTask{url: url, lane: string(name), forced: true}, true
		}
		if starved {
			return p.nextStarvedRevivalLocked(name, now, deadCandidates)
		}
		for p.sched.reviveHeap.Len() > 0 {
			item := p.sched.reviveHeap[0]
			if item.DueAt.After(now) {
				break
			}
			item = p.sched.reviveHeap.popDueTracked(now, p.sched.reviveItems)
			state, ok := cache.Get(item.URL)
			if !ok || !state.IsDead || !sameDue(item.DueAt, state.ReviveAt) {
				continue
			}
			if _, ok := p.sched.inflight[item.URL]; ok {
				continue
			}
			p.sched.inflight[item.URL] = struct{}{}
			p.sched.laneInflight[string(name)]++
			return scheduledTask{url: item.URL, lane: string(name)}, true
		}
	}
	return scheduledTask{}, false
}

func (p *ProxyPool) canBorrowLocked(name lane, now time.Time, cap int) bool {
	if p.limiter.Inflight() >= p.limiter.Limit() || cap == 0 && p.laneQueuedLocked(name, now) == 0 {
		return false
	}
	for other, count := range p.sched.laneInflight {
		if lane(other) == name || count == 0 {
			continue
		}
		if p.laneQueuedLocked(lane(other), now) > 0 {
			return false
		}
	}
	for _, other := range []lane{laneForeground, laneBackground, laneLiveness, laneRevival} {
		if other == name {
			continue
		}
		if p.laneQueuedLocked(other, now) > 0 {
			return false
		}
	}
	return true
}

func (p *ProxyPool) laneQueuedLocked(name lane, now time.Time) int {
	if name == laneForeground || name == laneBackground {
		return len(p.sched.queued)
	}
	if name == laneLiveness {
		count := 0
		for _, item := range p.sched.liveHeap {
			if !item.DueAt.After(now) {
				count++
			}
		}
		return count
	}
	count := len(p.sched.forcedQ)
	for _, item := range p.sched.reviveHeap {
		if !item.DueAt.After(now) {
			count++
		}
	}
	return count
}

func (p *ProxyPool) nextStarvedRevivalLocked(name lane, now time.Time, entries []deadEntry) (scheduledTask, bool) {
	if name != laneRevival {
		return scheduledTask{}, false
	}
	candidates := make([]deadEntry, 0, len(entries))
	for _, entry := range entries {
		if _, ok := p.sched.inflight[entry.URL]; !ok {
			candidates = append(candidates, entry)
		}
	}
	sort.Slice(candidates, func(i, j int) bool {
		si, sj := candidates[i], candidates[j]
		if si.Soft != sj.Soft {
			return si.Soft
		}
		if si.ReviveAt.IsZero() != sj.ReviveAt.IsZero() {
			return !si.ReviveAt.IsZero()
		}
		return si.ReviveAt.Before(sj.ReviveAt)
	})
	if len(candidates) == 0 {
		return scheduledTask{}, false
	}
	entry := candidates[0]
	p.sched.inflight[entry.URL] = struct{}{}
	p.sched.laneInflight[string(laneRevival)]++
	return scheduledTask{url: entry.URL, lane: string(laneRevival)}, true
}

func (p *ProxyPool) cacheSnapshot() CacheSource {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.cache
}

func (p *ProxyPool) cacheAll() []ProxyState {
	p.mu.RLock()
	cache := p.cache
	p.mu.RUnlock()
	if cache == nil {
		return nil
	}
	return cache.All()
}
