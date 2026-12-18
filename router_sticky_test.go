package proxypool

import (
	"fmt"
	"testing"
	"time"
)

// A session that ends never reads its sticky key again. Setting other keys
// must still drop the expired entry.
func TestSetStickyDropsExpiredEntriesOfEndedSessions(t *testing.T) {
	router := NewRouter(nil)
	router.setSticky("ended", "http://proxy-a.example:8080", time.Millisecond)
	time.Sleep(5 * time.Millisecond)

	router.mu.Lock()
	router.stickySweptAt = time.Now().Add(-stickySweepInterval)
	router.mu.Unlock()
	router.setSticky("active", "http://proxy-b.example:8080", time.Hour)

	router.mu.Lock()
	_, ended := router.sticky["ended"]
	_, active := router.sticky["active"]
	router.mu.Unlock()
	if ended || !active {
		t.Fatalf("sticky entries: ended kept=%v active held=%v", ended, active)
	}
}

func TestSetStickyHoldsAtMostMaxEntries(t *testing.T) {
	router := NewRouter(nil)
	for i := range maxStickyEntries + 10 {
		router.setSticky(fmt.Sprintf("session-%d", i), "http://proxy.example:8080", time.Hour)
	}
	router.mu.Lock()
	count := len(router.sticky)
	_, newest := router.sticky[fmt.Sprintf("session-%d", maxStickyEntries+9)]
	router.mu.Unlock()
	if count > maxStickyEntries || !newest {
		t.Fatalf("sticky entries = %d (max %d), newest held=%v", count, maxStickyEntries, newest)
	}
}
