package proxypool

import (
	"container/heap"
	"math"
	"sort"
	"strings"
	"sync"
	"time"
)

type deadEntry struct {
	URL           string
	Location      string
	LastCheckedAt time.Time
	ReviveAt      time.Time
	Soft          bool
	heapIndex     int
}

func deadEntryLess(a, b *deadEntry) bool {
	if a.Soft != b.Soft {
		return a.Soft
	}
	if a.ReviveAt.IsZero() != b.ReviveAt.IsZero() {
		return !a.ReviveAt.IsZero()
	}
	if !a.ReviveAt.Equal(b.ReviveAt) {
		return a.ReviveAt.Before(b.ReviveAt)
	}
	return a.URL < b.URL
}

type deadPriorityHeap []*deadEntry

func (h deadPriorityHeap) Len() int { return len(h) }
func (h deadPriorityHeap) Less(i, j int) bool {
	return deadEntryLess(h[i], h[j])
}
func (h deadPriorityHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].heapIndex = i
	h[j].heapIndex = j
}
func (h *deadPriorityHeap) Push(x any) {
	entry := x.(*deadEntry)
	entry.heapIndex = len(*h)
	*h = append(*h, entry)
}
func (h *deadPriorityHeap) Pop() any {
	old := *h
	n := len(old)
	entry := old[n-1]
	old[n-1] = nil
	entry.heapIndex = -1
	*h = old[:n-1]
	return entry
}

type aliveIndex struct {
	mu        sync.RWMutex
	items     map[string]ProxyInfo
	dead      map[string]*deadEntry
	deadHeap  deadPriorityHeap
	deadByLoc map[string]map[string]struct{}
	cached    []ProxyInfo
	dirty     bool
	builtAt   time.Time
	// onAlive is called without the lock held after a proxy was stored as alive
	// or the whole index was replaced.
	onAlive func()
}

func newAliveIndex() *aliveIndex {
	return &aliveIndex{
		items:     make(map[string]ProxyInfo),
		dead:      make(map[string]*deadEntry),
		deadByLoc: make(map[string]map[string]struct{}),
		dirty:     true,
	}
}

func (i *aliveIndex) upsert(state ProxyState) {
	i.mu.Lock()
	alive := i.upsertLocked(state)
	hook := i.onAlive
	i.mu.Unlock()
	if alive && hook != nil {
		hook()
	}
}

func (i *aliveIndex) upsertLocked(state ProxyState) bool {
	info, alive := proxyInfoFromState(state), !state.IsDead && !state.Suspect
	if alive {
		i.removeDeadLocked(state.URL)
		i.items[state.URL] = info
	} else {
		delete(i.items, state.URL)
		if state.IsDead {
			i.addDeadLocked(state)
		} else {
			i.removeDeadLocked(state.URL)
		}
	}
	i.dirty = true
	return alive
}

func (i *aliveIndex) addDeadLocked(state ProxyState) {
	loc := strings.ToUpper(state.Location)
	if entry, exists := i.dead[state.URL]; exists {
		if entry.Location != loc {
			i.removeDeadLocLocked(entry.Location, state.URL)
			entry.Location = loc
			i.addDeadLocLocked(loc, state.URL)
		}
		entry.LastCheckedAt = state.LastCheckedAt
		entry.ReviveAt = state.ReviveAt
		entry.Soft = state.FailReason.Soft()
		if entry.heapIndex >= 0 && entry.heapIndex < len(i.deadHeap) {
			heap.Fix(&i.deadHeap, entry.heapIndex)
		}
		return
	}
	entry := &deadEntry{
		URL:           state.URL,
		Location:      loc,
		LastCheckedAt: state.LastCheckedAt,
		ReviveAt:      state.ReviveAt,
		Soft:          state.FailReason.Soft(),
		heapIndex:     -1,
	}
	i.dead[state.URL] = entry
	i.addDeadLocLocked(loc, state.URL)
	heap.Push(&i.deadHeap, entry)
}

func (i *aliveIndex) addDeadLocLocked(location, url string) {
	if location == "" {
		return
	}
	set := i.deadByLoc[location]
	if set == nil {
		set = make(map[string]struct{})
		i.deadByLoc[location] = set
	}
	set[url] = struct{}{}
}

func (i *aliveIndex) removeDeadLocLocked(location, url string) {
	if location == "" {
		return
	}
	if set := i.deadByLoc[location]; set != nil {
		delete(set, url)
		if len(set) == 0 {
			delete(i.deadByLoc, location)
		}
	}
}

func (i *aliveIndex) removeDeadLocked(url string) {
	entry, ok := i.dead[url]
	if !ok {
		return
	}
	delete(i.dead, url)
	if entry.heapIndex >= 0 && entry.heapIndex < len(i.deadHeap) {
		heap.Remove(&i.deadHeap, entry.heapIndex)
	}
	i.removeDeadLocLocked(entry.Location, url)
}

func (i *aliveIndex) delete(url string) {
	i.mu.Lock()
	defer i.mu.Unlock()
	if _, existed := i.items[url]; existed {
		delete(i.items, url)
		i.dirty = true
	}
	i.removeDeadLocked(url)
}

func (i *aliveIndex) replace(states []ProxyState) {
	i.mu.Lock()
	i.replaceLocked(states)
	hook := i.onAlive
	i.mu.Unlock()
	if hook != nil {
		hook()
	}
}

func (i *aliveIndex) replaceLocked(states []ProxyState) {
	i.items = make(map[string]ProxyInfo, len(states))
	i.dead = make(map[string]*deadEntry)
	i.deadHeap = nil
	i.deadByLoc = make(map[string]map[string]struct{})
	for _, state := range states {
		if !state.IsDead && !state.Suspect {
			i.items[state.URL] = proxyInfoFromState(state)
		} else if state.IsDead {
			loc := strings.ToUpper(state.Location)
			if existing, ok := i.dead[state.URL]; ok {
				if existing.Location != loc {
					i.removeDeadLocLocked(existing.Location, state.URL)
					existing.Location = loc
					i.addDeadLocLocked(loc, state.URL)
				}
				existing.LastCheckedAt = state.LastCheckedAt
				existing.ReviveAt = state.ReviveAt
				existing.Soft = state.FailReason.Soft()
				continue
			}
			entry := &deadEntry{
				URL:           state.URL,
				Location:      loc,
				LastCheckedAt: state.LastCheckedAt,
				ReviveAt:      state.ReviveAt,
				Soft:          state.FailReason.Soft(),
				heapIndex:     len(i.deadHeap),
			}
			i.dead[state.URL] = entry
			i.deadHeap = append(i.deadHeap, entry)
			i.addDeadLocLocked(loc, state.URL)
		}
	}
	heap.Init(&i.deadHeap)
	i.cached = nil
	i.dirty = true
	i.builtAt = time.Time{}
}

func (i *aliveIndex) count() int {
	i.mu.RLock()
	defer i.mu.RUnlock()
	return len(i.items)
}

func (i *aliveIndex) deadCount() int {
	i.mu.RLock()
	defer i.mu.RUnlock()
	return len(i.dead)
}

func (i *aliveIndex) deadInCountries(countries map[string]struct{}, now time.Time, cooldown time.Duration) []deadEntry {
	i.mu.RLock()
	defer i.mu.RUnlock()
	var picks []deadEntry
	for country := range countries {
		urls := i.deadByLoc[country]
		for url := range urls {
			entry, ok := i.dead[url]
			if !ok || now.Sub(entry.LastCheckedAt) < cooldown {
				continue
			}
			picks = append(picks, *entry)
		}
	}
	return picks
}

// nextDead returns the highest-priority dead proxy not rejected by skip using
// a best-first traversal of deadHeap, visiting only skipped prefixes instead of
// copying or sorting all dead entries.
func (i *aliveIndex) nextDead(skip func(string) bool) (deadEntry, bool) {
	i.mu.RLock()
	defer i.mu.RUnlock()
	if len(i.deadHeap) == 0 {
		return deadEntry{}, false
	}
	if skip == nil || !skip(i.deadHeap[0].URL) {
		return *i.deadHeap[0], true
	}
	frontier := make([]int, 0, 16)
	pushFrontier := func(position int) {
		frontier = append(frontier, position)
		for child := len(frontier) - 1; child > 0; {
			parent := (child - 1) / 2
			if !deadEntryLess(i.deadHeap[frontier[child]], i.deadHeap[frontier[parent]]) {
				break
			}
			frontier[parent], frontier[child] = frontier[child], frontier[parent]
			child = parent
		}
	}
	popFrontier := func() int {
		top := frontier[0]
		last := len(frontier) - 1
		frontier[0] = frontier[last]
		frontier = frontier[:last]
		for parent := 0; ; {
			left := 2*parent + 1
			if left >= len(frontier) {
				break
			}
			smallest := left
			if right := left + 1; right < len(frontier) && deadEntryLess(i.deadHeap[frontier[right]], i.deadHeap[frontier[left]]) {
				smallest = right
			}
			if !deadEntryLess(i.deadHeap[frontier[smallest]], i.deadHeap[frontier[parent]]) {
				break
			}
			frontier[parent], frontier[smallest] = frontier[smallest], frontier[parent]
			parent = smallest
		}
		return top
	}
	if len(i.deadHeap) > 1 {
		pushFrontier(1)
	}
	if len(i.deadHeap) > 2 {
		pushFrontier(2)
	}
	for len(frontier) > 0 {
		position := popFrontier()
		entry := i.deadHeap[position]
		if !skip(entry.URL) {
			return *entry, true
		}
		if left := 2*position + 1; left < len(i.deadHeap) {
			pushFrontier(left)
		}
		if right := 2*position + 2; right < len(i.deadHeap) {
			pushFrontier(right)
		}
	}
	return deadEntry{}, false
}

func (i *aliveIndex) list(filter ProxyFilter) []ProxyInfo {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.ensureCachedLocked()
	matches := make([]ProxyInfo, 0, len(i.cached))
	for _, item := range i.cached {
		if filter.Location != nil && !strings.EqualFold(item.Location, *filter.Location) {
			continue
		}
		if filter.MaxLatency != nil && item.Latency > *filter.MaxLatency {
			continue
		}
		if filter.MinScore != nil && item.Score < *filter.MinScore {
			continue
		}
		matches = append(matches, item)
	}
	if filter.Limit != nil && *filter.Limit > 0 && len(matches) > *filter.Limit {
		matches = matches[:*filter.Limit]
	}
	return append([]ProxyInfo(nil), matches...)
}

func (i *aliveIndex) ensureCachedLocked() {
	if !i.dirty {
		return
	}
	count := len(i.items)
	if count == 0 {
		// Drop the backing array so deleted proxy strings can be collected.
		i.cached = nil
		i.builtAt = time.Now()
		i.dirty = false
		return
	}
	if cap(i.cached) > 0 && count*2 < cap(i.cached) {
		// Reusing a peak-sized array would keep removed ProxyInfo values alive.
		i.cached = make([]ProxyInfo, 0, count)
	} else {
		if cap(i.cached) > 0 {
			clear(i.cached[:cap(i.cached)])
		}
		i.cached = i.cached[:0]
	}
	for _, info := range i.items {
		i.cached = append(i.cached, info)
	}
	if cap(i.cached) > len(i.cached) {
		clear(i.cached[len(i.cached):cap(i.cached)])
	}
	sort.Slice(i.cached, func(a, b int) bool {
		return i.cached[a].Latency < i.cached[b].Latency
	})
	i.builtAt = time.Now()
	i.dirty = false
}

// match returns up to max alive proxies in latency order whose location is in
// countries (empty = any) and whose URL is not in exclude.
func (i *aliveIndex) match(countries []string, exclude map[string]struct{}, max int) []ProxyInfo {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.ensureCachedLocked()
	out := make([]ProxyInfo, 0, min(max, len(i.cached)))
	for _, item := range i.cached {
		if len(out) >= max {
			break
		}
		if _, skip := exclude[item.URL]; skip {
			continue
		}
		if len(countries) > 0 && !locationIn(countries, item.Location) {
			continue
		}
		out = append(out, item)
	}
	return out
}

// countByLocation returns the number of alive proxies per upper-case location
// and the total alive count.
func (i *aliveIndex) countByLocation() (map[string]int, int) {
	i.mu.RLock()
	defer i.mu.RUnlock()
	counts := make(map[string]int)
	for _, info := range i.items {
		counts[strings.ToUpper(info.Location)]++
	}
	return counts, len(i.items)
}

func locationIn(countries []string, location string) bool {
	for _, c := range countries {
		if strings.EqualFold(c, location) {
			return true
		}
	}
	return false
}

func proxyInfoFromState(item ProxyState) ProxyInfo {
	return ProxyInfo{
		URL:         item.URL,
		IP:          item.IP,
		Port:        item.Port,
		Location:    item.Location,
		Latency:     item.Latency,
		Score:       math.Round(item.Score*100) / 100,
		LastChecked: item.LastCheckedAt,
	}
}
