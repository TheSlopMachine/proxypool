package proxypool

import (
	"sync"
)

// memoryCache provides a thread-safe, passive in-memory implementation of CacheSource.
type memoryCache struct {
	mu   sync.RWMutex
	data map[string]ProxyState
}

// newMemoryCache initializes an in-memory cache backend.
func newMemoryCache() *memoryCache {
	return &memoryCache{
		data: make(map[string]ProxyState),
	}
}

// NewMemoryCache returns the default thread-safe in-memory CacheSource.
// Pass it to NewPool when no custom storage backend is needed.
func NewMemoryCache() CacheSource {
	return newMemoryCache()
}

func cloneMetadata(in map[string]string) map[string]string {
	if in == nil {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func cloneProxyState(state ProxyState) ProxyState {
	state.Metadata = cloneMetadata(state.Metadata)
	return state
}

func (m *memoryCache) Get(url string) (ProxyState, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	state, exists := m.data[url]
	if !exists {
		return ProxyState{}, false
	}
	return cloneProxyState(state), true
}

func (m *memoryCache) Set(state ProxyState) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.data[state.URL] = cloneProxyState(state)
}

func (m *memoryCache) All() []ProxyState {
	m.mu.RLock()
	defer m.mu.RUnlock()
	list := make([]ProxyState, 0, len(m.data))
	for _, v := range m.data {
		list = append(list, cloneProxyState(v))
	}
	return list
}

func (m *memoryCache) Delete(url string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.data, url)
}

// Clear drops every stored state and replaces the backing map. Delete only
// removes one key, so the map keeps the buckets it grew to; Clear is what
// returns that capacity.
func (m *memoryCache) Clear() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.data = make(map[string]ProxyState)
}

// compact rebuilds the backing map when a mass delete left far fewer entries
// than the map grew to hold. Clear remains the full drop.
func (m *memoryCache) compact() {
	m.mu.Lock()
	defer m.mu.Unlock()
	next := make(map[string]ProxyState, len(m.data))
	for url, state := range m.data {
		next[url] = state
	}
	m.data = next
}
