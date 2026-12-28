package proxypool

// mapsNeedRebuild reports whether a mass delete left far fewer entries than
// the maps grew to hold. Go maps keep peak bucket capacity after delete.
func mapsNeedRebuild(previous, remaining int) bool {
	if previous <= 0 || remaining >= previous {
		return false
	}
	if remaining == 0 {
		return true
	}
	return remaining*2 < previous
}

func cloneStructMap[V any](in map[string]V) map[string]V {
	out := make(map[string]V, len(in))
	for key, value := range in {
		out[key] = value
	}
	return out
}

func cloneHinted(in map[string][]queuedCandidate) map[string][]queuedCandidate {
	out := make(map[string][]queuedCandidate, len(in))
	for country, list := range in {
		out[country] = append([]queuedCandidate(nil), list...)
	}
	return out
}

// compactMapsLocked rebuilds scheduler maps so peak bucket capacity is
// released after a mass delete. Queues and heaps stay in place.
func (s *scheduler) compactMapsLocked() {
	s.queued = cloneStructMap(s.queued)
	s.inflight = cloneStructMap(s.inflight)
	s.liveItems = cloneStructMap(s.liveItems)
	s.reviveItems = cloneStructMap(s.reviveItems)
	s.forced = cloneStructMap(s.forced)
	s.hinted = cloneHinted(s.hinted)
	nextLanes := make(map[string]int, len(s.laneInflight))
	for lane, count := range s.laneInflight {
		nextLanes[lane] = count
	}
	s.laneInflight = nextLanes
}

func compactMemoryCache(cache CacheSource) {
	switch typed := cache.(type) {
	case *indexedCacheSource:
		compactMemoryCache(typed.inner)
	case *memoryCache:
		typed.compact()
	}
}

// rebuildAfterMassDelete replaces index, scheduler, and memory-cache maps
// after source GC removed a large batch. Reset remains the full drop.
func (p *ProxyPool) rebuildAfterMassDelete(states []ProxyState) {
	p.index.replace(states)
	p.sched.mu.Lock()
	p.sched.compactMapsLocked()
	p.sched.mu.Unlock()
	p.mu.RLock()
	cache := p.cache
	p.mu.RUnlock()
	compactMemoryCache(cache)
}

func cacheAliveDeadCounts(states []ProxyState) (alive, dead int) {
	for _, state := range states {
		if state.IsDead {
			dead++
			continue
		}
		if !state.Suspect {
			alive++
		}
	}
	return alive, dead
}

// resyncIndexFromCache rebuilds the alive index when it disagrees with the
// cache. That happens if a caller still mutates the original CacheSource
// handle after NewPool.
func (p *ProxyPool) resyncIndexFromCache() {
	states := p.cacheAll()
	alive, dead := cacheAliveDeadCounts(states)
	if alive == p.index.count() && dead == p.index.deadCount() {
		return
	}
	p.index.replace(states)
}
