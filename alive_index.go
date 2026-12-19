package proxypool

import (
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
}

type aliveIndex struct {
	mu        sync.RWMutex
	items     map[string]ProxyInfo
	dead      map[string]deadEntry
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
		dead:      make(map[string]deadEntry),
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
	i.removeDeadLocked(state.URL)
	if alive {
		i.items[state.URL] = info
	} else {
		delete(i.items, state.URL)
		if state.IsDead {
			i.addDeadLocked(state)
		}
	}
	i.dirty = true
	return alive
}

func (i *aliveIndex) addDeadLocked(state ProxyState) {
	loc := strings.ToUpper(state.Location)
	i.dead[state.URL] = deadEntry{
		URL:           state.URL,
		Location:      loc,
		LastCheckedAt: state.LastCheckedAt,
		ReviveAt:      state.ReviveAt,
		Soft:          state.FailReason.Soft(),
	}
	if loc != "" {
		set := i.deadByLoc[loc]
		if set == nil {
			set = make(map[string]struct{})
			i.deadByLoc[loc] = set
		}
		set[state.URL] = struct{}{}
	}
}

func (i *aliveIndex) removeDeadLocked(url string) {
	entry, ok := i.dead[url]
	if !ok {
		return
	}
	delete(i.dead, url)
	if entry.Location != "" {
		if set := i.deadByLoc[entry.Location]; set != nil {
			delete(set, url)
			if len(set) == 0 {
				delete(i.deadByLoc, entry.Location)
			}
		}
	}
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
	i.dead = make(map[string]deadEntry)
	i.deadByLoc = make(map[string]map[string]struct{})
	for _, state := range states {
		if !state.IsDead && !state.Suspect {
			i.items[state.URL] = proxyInfoFromState(state)
		} else if state.IsDead {
			i.addDeadLocked(state)
		}
	}
	i.cached = nil
	i.dirty = true
	i.builtAt = time.Time{}
}

func (i *aliveIndex) count() int {
	i.mu.RLock()
	defer i.mu.RUnlock()
	return len(i.items)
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
			picks = append(picks, entry)
		}
	}
	return picks
}

func (i *aliveIndex) allDead() []deadEntry {
	i.mu.RLock()
	defer i.mu.RUnlock()
	out := make([]deadEntry, 0, len(i.dead))
	for _, entry := range i.dead {
		out = append(out, entry)
	}
	return out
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
	i.cached = i.cached[:0]
	for _, info := range i.items {
		i.cached = append(i.cached, info)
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
