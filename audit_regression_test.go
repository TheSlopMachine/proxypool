package proxypool

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestRouterTransportSharesAndClosesDefaultDirect(t *testing.T) {
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "ok")
	}))
	defer target.Close()

	router := NewRouter(&mockRouterBackend{})
	rt1 := router.Transport(nil, nil).(*routerRoundTripper)
	rt2 := router.Transport(nil, nil).(*routerRoundTripper)
	if rt1.defaultDirect != rt2.defaultDirect {
		t.Fatal("Transport calls must share a single defaultDirect *http.Transport")
	}

	c, s := net.Pipe()
	done := make(chan error, 1)
	go func() {
		done <- router.ServeConn(context.Background(), s, RoutePolicy{Direct: true})
	}()
	client := &http.Client{
		Transport: &http.Transport{
			DialContext: func(context.Context, string, string) (net.Conn, error) { return c, nil },
		},
	}
	resp, err := client.Get(target.URL)
	if err != nil {
		t.Fatalf("ServeConn HTTP: %v", err)
	}
	_, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	c.Close()
	<-done

	router.Close()
	router.mu.Lock()
	afterClose := router.defaultDirect
	router.mu.Unlock()
	if afterClose != nil {
		t.Fatal("router.Close must release defaultDirect transport")
	}
}

func TestScheduleHeapDeduplicatesPerURL(t *testing.T) {
	s := &scheduler{
		queued:      make(map[string]struct{}),
		hinted:      make(map[string][]queuedCandidate),
		inflight:    make(map[string]struct{}),
		liveItems:   make(map[string]*scheduleItem),
		reviveItems: make(map[string]*scheduleItem),
	}
	base := time.Now().UTC()
	for i := range 25 {
		heapPushUnique(&s.liveHeap, s.liveItems, "http://1.2.3.4:8080", base.Add(time.Duration(i+1)*time.Minute))
		heapPushUnique(&s.reviveHeap, s.reviveItems, "http://5.6.7.8:8080", base.Add(time.Duration(i+1)*time.Hour))
	}
	if s.liveHeap.Len() != 1 {
		t.Fatalf("liveHeap accumulated %d entries for 1 URL, want 1", s.liveHeap.Len())
	}
	if s.reviveHeap.Len() != 1 {
		t.Fatalf("reviveHeap accumulated %d entries for 1 URL, want 1", s.reviveHeap.Len())
	}
	if !s.liveHeap[0].DueAt.Equal(base.Add(25 * time.Minute)) {
		t.Fatalf("liveHeap DueAt not updated: got %v", s.liveHeap[0].DueAt)
	}
	heapRemoveUnique(&s.reviveHeap, s.reviveItems, "http://5.6.7.8:8080")
	if s.reviveHeap.Len() != 0 || len(s.reviveItems) != 0 {
		t.Fatalf("reviveHeap remove failed: len=%d map=%d", s.reviveHeap.Len(), len(s.reviveItems))
	}
}

func TestServeConnSOCKS4RejectsUnboundedFields(t *testing.T) {
	router := NewRouter(&mockRouterBackend{})
	defer router.Close()

	// Unbounded userid (> maxSOCKS4StringLen) with no NUL terminator.
	c1, s1 := net.Pipe()
	errCh := make(chan error, 1)
	go func() {
		errCh <- router.ServeConn(context.Background(), s1, RoutePolicy{Direct: true})
	}()
	header := []byte{0x04, 0x01, 0x00, 0x50, 127, 0, 0, 1}
	payload := append(header, bytes.Repeat([]byte{'a'}, 1024)...)
	_, _ = c1.Write(payload)
	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("expected error for oversized SOCKS4 userid")
		}
	case <-time.After(time.Second):
		c1.Close()
		t.Fatal("ServeConn did not reject oversized SOCKS4 userid promptly")
	}
	c1.Close()

	// Unbounded SOCKS4a domain with no NUL terminator.
	c2, s2 := net.Pipe()
	errCh2 := make(chan error, 1)
	go func() {
		errCh2 <- router.ServeConn(context.Background(), s2, RoutePolicy{Direct: true})
	}()
	header2 := []byte{0x04, 0x01, 0x00, 0x50, 0, 0, 0, 1, 0x00}
	payload2 := append(header2, bytes.Repeat([]byte{'b'}, 1024)...)
	_, _ = c2.Write(payload2)
	select {
	case err := <-errCh2:
		if err == nil {
			t.Fatal("expected error for oversized SOCKS4a domain")
		}
	case <-time.After(time.Second):
		c2.Close()
		t.Fatal("ServeConn did not reject oversized SOCKS4a domain promptly")
	}
	c2.Close()
}

func TestServeConnHTTPRejectsOversizedHeaders(t *testing.T) {
	router := NewRouter(&mockRouterBackend{})
	defer router.Close()

	c, s := net.Pipe()
	errCh := make(chan error, 1)
	go func() {
		errCh <- router.ServeConn(context.Background(), s, RoutePolicy{Direct: true})
	}()
	go func() {
		_, _ = io.WriteString(c, "GET http://example.com/ HTTP/1.1\r\nHost: example.com\r\n")
		line := "X-Pad: " + strings.Repeat("A", 1024) + "\r\n"
		for range 128 {
			if _, err := io.WriteString(c, line); err != nil {
				return
			}
		}
		_, _ = io.WriteString(c, "\r\n")
	}()
	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("expected error for oversized HTTP headers")
		}
	case <-time.After(2 * time.Second):
		c.Close()
		t.Fatal("ServeConn did not reject oversized HTTP headers promptly")
	}
	c.Close()
}

func TestServeConnPipeUnblocksOnContextCancel(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			// Hold connection open until closed.
			go func(conn net.Conn) {
				defer conn.Close()
				_, _ = io.Copy(io.Discard, conn)
			}(c)
		}
	}()

	router := NewRouter(&mockRouterBackend{})
	defer router.Close()

	c, s := net.Pipe()
	defer c.Close()

	before := runtime.NumGoroutine()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- router.ServeConn(ctx, s, RoutePolicy{Direct: true})
	}()

	_, err = fmt.Fprintf(c, "CONNECT %s HTTP/1.1\r\nHost: %s\r\n\r\n", ln.Addr().String(), ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 64)
	_ = c.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := c.Read(buf); err != nil {
		t.Fatalf("read CONNECT reply: %v", err)
	}

	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("ServeConn did not return after ctx cancellation")
	}
	// Give goroutines a moment to exit.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= before+1 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("goroutines leaked: before=%d after=%d", before, runtime.NumGoroutine())
}

func TestQueuesClearPoppedSlots(t *testing.T) {
	s := &scheduler{
		candQ:   []queuedCandidate{{URL: "http://1.1.1.1:80", Source: "s1"}, {URL: "http://2.2.2.2:80", Source: "s1"}},
		hinted:  map[string][]queuedCandidate{"US": {{URL: "http://3.3.3.3:80", Source: "s1", Country: "US"}, {URL: "http://4.4.4.4:80", Source: "s1", Country: "US"}}},
		queued:  map[string]struct{}{"http://1.1.1.1:80": {}, "http://2.2.2.2:80": {}, "http://3.3.3.3:80": {}, "http://4.4.4.4:80": {}},
		forced:  map[string]struct{}{"http://5.5.5.5:80": {}},
		forcedQ: []string{"http://5.5.5.5:80"},
	}
	// Pop one hinted candidate and verify backing slot is cleared.
	hintBacking := s.hinted["US"]
	if _, ok := s.popCandidateLocked(map[string]struct{}{"US": {}}); !ok {
		t.Fatal("expected hinted candidate")
	}
	if hintBacking[0].URL != "" || hintBacking[0].Source != "" {
		t.Fatalf("popped hinted slot retained references: %+v", hintBacking[0])
	}
	// Pop one normal candidate and verify backing slot is cleared.
	candBacking := s.candQ
	if _, ok := s.popCandidateLocked(nil); !ok {
		t.Fatal("expected queued candidate")
	}
	if candBacking[0].URL != "" || candBacking[0].Source != "" {
		t.Fatalf("popped candQ slot retained references: %+v", candBacking[0])
	}
	// Pop forcedQ item via popForcedLocked and verify cleared.
	forcedBacking := s.forcedQ
	url, ok := s.popForcedLocked()
	if !ok || url != "http://5.5.5.5:80" {
		t.Fatalf("unexpected forced pop: %q %v", url, ok)
	}
	if forcedBacking[0] != "" {
		t.Fatalf("popped forcedQ slot retained reference: %q", forcedBacking[0])
	}
	if s.forcedQ != nil {
		t.Fatalf("empty forcedQ must be nil, got len=%d cap=%d", len(s.forcedQ), cap(s.forcedQ))
	}
}

func TestTransportForNormalizesHTTPProxyURL(t *testing.T) {
	tr, err := TransportFor("  203.0.113.10:8080  ", time.Second)
	if err != nil {
		t.Fatalf("TransportFor bare host:port failed: %v", err)
	}
	req, _ := http.NewRequest(http.MethodGet, "https://example.com", nil)
	proxied, err := tr.Proxy(req)
	if err != nil {
		t.Fatalf("Proxy func failed: %v", err)
	}
	if proxied == nil || proxied.String() != "http://203.0.113.10:8080" {
		t.Fatalf("unexpected proxy URL: %v", proxied)
	}
}

func TestParseTargetAndSOCKS4RejectInjection(t *testing.T) {
	badTargets := []string{
		"example.com\r\nX-Injected: 1:443",
		"example.com\nX-Injected: 1:443",
		"example.com\x00evil.com:443",
		"example.com evil.com:443",
		"example.com/path:443",
	}
	for _, target := range badTargets {
		if _, _, err := parseTarget(target); err == nil {
			t.Errorf("parseTarget(%q) must fail", target)
		}
	}
	// SOCKS4 username containing NUL must fail before dialing/writing.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	p := parsedProxy{scheme: "socks4", host: "127.0.0.1", port: ln.Addr().(*net.TCPAddr).Port, username: "a\x00evil.com", hasAuth: true}
	if _, err := p.dialSOCKS4(context.Background(), "93.184.216.34:443", time.Second); err == nil {
		t.Fatal("dialSOCKS4 must reject NUL byte in username")
	}
}

func TestPoolDialControlBlocksPrivateResolution(t *testing.T) {
	p, err := NewPool(NewMemoryCache())
	if err != nil {
		t.Fatal(err)
	}
	ctrl := p.dialControl()
	if ctrl == nil {
		t.Fatal("expected non-nil dialControl")
	}
	for _, addr := range []string{"127.0.0.1:8080", "169.254.169.254:80", "10.0.0.1:3128", "[::1]:8080"} {
		if err := ctrl("tcp", addr, nil); !errors.Is(err, ErrTargetBlocked) {
			t.Errorf("dialControl(%q) = %v, want ErrTargetBlocked", addr, err)
		}
	}
	if err := ctrl("tcp", "203.0.113.10:8080", nil); err != nil {
		t.Errorf("dialControl(public) = %v, want nil", err)
	}
	// Hostname resolving to loopback must be blocked by verifyHandshakeWithControl.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	port := ln.Addr().(*net.TCPAddr).Port
	err = verifyHandshakeWithControl(context.Background(), fmt.Sprintf("http://localhost:%d", port), time.Second, ctrl)
	if !errors.Is(err, ErrTargetBlocked) {
		t.Fatalf("expected DNS-rebound localhost handshake to be blocked, got %v", err)
	}
}

func TestNetHealthDoesNotFollowRedirects(t *testing.T) {
	var hit atomic.Int32
	secret := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hit.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer secret.Close()

	redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, secret.URL, http.StatusFound)
	}))
	defer redirector.Close()

	h := newNetHealth()
	_, _ = h.probeURL(context.Background(), redirector.URL)
	if hit.Load() != 0 {
		t.Fatalf("netHealth followed redirect %d times", hit.Load())
	}
}

func TestMetadataConcurrentAccessNoRace(t *testing.T) {
	p, err := NewPool(NewMemoryCache())
	if err != nil {
		t.Fatal(err)
	}
	url := "http://203.0.113.55:8080"
	p.cache.Set(ProxyState{URL: url, IP: "203.0.113.55", Port: 8080, Metadata: map[string]string{"k": "0"}})

	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := range 50 {
				p.UpdateMetadata(url, func(m map[string]string) {
					m[fmt.Sprintf("g%d", id)] = fmt.Sprintf("%d", j)
				})
				_ = p.GetMetadata(url)
				p.MarkDead(url, "test")
				p.mu.Lock()
				if cur, ok := p.cache.Get(url); ok {
					merged := mergeManualMark(cur, ProxyState{URL: url, Metadata: map[string]string{"probe": "1"}})
					p.cache.Set(merged)
				}
				p.mu.Unlock()
			}
		}(i)
	}
	wg.Wait()
}

func TestSuspectDoesNotClearInflight(t *testing.T) {
	p, err := NewPool(NewMemoryCache())
	if err != nil {
		t.Fatal(err)
	}
	url := "http://203.0.113.77:8080"
	p.cache.Set(ProxyState{URL: url, IP: "203.0.113.77", Port: 8080, LastCheckedAt: time.Now().UTC()})
	p.sched.mu.Lock()
	p.sched.inflight[url] = struct{}{}
	p.sched.mu.Unlock()

	if !p.Suspect(url, FailTimeout) {
		t.Fatal("Suspect returned false")
	}
	p.sched.mu.Lock()
	_, stillInflight := p.sched.inflight[url]
	p.sched.mu.Unlock()
	if !stillInflight {
		t.Fatal("Suspect must not clear inflight marker while a check is running")
	}
}

func TestRefreshTerminatesOnBadNetworkSoftCandidateFail(t *testing.T) {
	p, err := NewPool(NewMemoryCache())
	if err != nil {
		t.Fatal(err)
	}
	p.candidateAllowed = func(string) bool { return true }
	p.SetTimeout(TimeoutConfig{Handshake: 50 * time.Millisecond, Probe: 50 * time.Millisecond})
	p.SetLimits(1, 1, 1)

	// Start a tarpit that accepts TCP and never replies so handshake times out (soft failure).
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				time.Sleep(200 * time.Millisecond)
			}(c)
		}
	}()

	proxyURL := "http://" + ln.Addr().String()
	p.RegisterProxySource(tcpProxySource{url: proxyURL})
	// Queue the candidate while the network is up; ingest skips new URLs
	// while NetHealth is down.
	p.ingestOnce(time.Now().UTC())
	p.netHealth.snapshot.Store(&NetSnapshot{State: NetDown, UpdatedAt: time.Now().UTC()})

	done := make(chan struct{})
	go func() {
		p.Refresh()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Refresh looped infinitely on soft candidate failure during bad network")
	}
	p.sched.mu.Lock()
	_, queued := p.sched.queued[proxyURL]
	p.sched.mu.Unlock()
	if !queued {
		t.Fatal("deferred candidate must remain queued for retry")
	}
}

type trackingCloser struct {
	io.Reader
	closed atomic.Bool
}

func (c *trackingCloser) Close() error {
	c.closed.Store(true)
	return nil
}

func TestRouterTransportClosesBodyAndPropagatesGetBodyError(t *testing.T) {
	// 1. transportFor error closes req.Body.
	body := &trackingCloser{Reader: strings.NewReader("payload")}
	router := NewRouter(&mockRouterBackend{proxies: []string{"ftp://invalid:21"}})
	defer router.Close()
	rt := router.Transport(nil, nil)
	req, _ := http.NewRequest(http.MethodPost, "http://example.com", body)
	if _, err := rt.RoundTrip(req); err == nil {
		t.Fatal("expected error for invalid proxy scheme")
	}
	if !body.closed.Load() {
		t.Fatal("req.Body must be closed when transportFor fails")
	}

	// 2. FallbackDirect returns GetBody error instead of sending consumed body.
	wantErr := errors.New("replay failed")
	deadAddr := "http://" + closedLoopback(t)
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Error("target must not be hit when GetBody fails")
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()

	router2 := NewRouter(&mockRouterBackend{proxies: []string{deadAddr}})
	defer router2.Close()
	rt2 := router2.Transport(func(*http.Request) (RoutePolicy, error) {
		return RoutePolicy{MaxAttempts: 1, Fallback: FallbackDirect, DialTimeout: time.Second}, nil
	}, nil)
	req2, _ := http.NewRequest(http.MethodPost, target.URL, io.NopCloser(strings.NewReader("data")))
	calls := 0
	req2.GetBody = func() (io.ReadCloser, error) {
		calls++
		return nil, wantErr
	}
	if _, err := rt2.RoundTrip(req2); !errors.Is(err, wantErr) {
		t.Fatalf("got %v, want %v (calls=%d)", err, wantErr, calls)
	}
}

func TestErrorRedactsProxyCredentials(t *testing.T) {
	secret := "super-secret-pass"
	_, err := normalizeProxyURL("http://alice:" + secret + "@:8080")
	if err == nil || strings.Contains(err.Error(), secret) {
		t.Fatalf("normalizeProxyURL (missing host) leaked secret or succeeded: %v", err)
	}
	_, err = normalizeProxyURL("http://alice:" + secret + "@203.0.113.10:8080/\x7f")
	if err == nil || strings.Contains(err.Error(), secret) {
		t.Fatalf("normalizeProxyURL (parse error) leaked secret or succeeded: %v", err)
	}
	_, err = TransportFor("ftp://alice:"+secret+"@203.0.113.10:21", time.Second)
	if err == nil || strings.Contains(err.Error(), secret) {
		t.Fatalf("TransportFor leaked secret or succeeded: %v", err)
	}
	_, err = DialThrough(context.Background(), "ftp://alice:"+secret+"@203.0.113.10:21", "1.1.1.1:443", time.Second)
	if err == nil || strings.Contains(err.Error(), secret) {
		t.Fatalf("DialThrough leaked secret or succeeded: %v", err)
	}
}

func TestLimiterAcquireCancelsPromptly(t *testing.T) {
	l := newLimiter(1)
	if err := l.Acquire(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer l.Release()

	ctx, cancel := context.WithCancel(context.Background())
	start := time.Now()
	go func() {
		time.Sleep(2 * time.Millisecond)
		cancel()
	}()
	err := l.Acquire(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want context.Canceled", err)
	}
	if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
		t.Fatalf("Acquire cancellation took too long: %v", elapsed)
	}
}

func TestAliveIndexCountAndLazySort(t *testing.T) {
	idx := newAliveIndex()
	idx.upsert(ProxyState{URL: "http://1.1.1.1:80", Latency: 50 * time.Millisecond})
	idx.upsert(ProxyState{URL: "http://2.2.2.2:80", Latency: 10 * time.Millisecond})
	_ = idx.list(ProxyFilter{}) // builds cache
	idx.upsert(ProxyState{URL: "http://3.3.3.3:80", Latency: 30 * time.Millisecond})
	idx.mu.RLock()
	dirty := idx.dirty
	idx.mu.RUnlock()
	if !dirty {
		t.Fatal("upsert must mark aliveIndex dirty for lazy sorting")
	}
	if got := idx.count(); got != 3 {
		t.Fatalf("count() = %d, want 3", got)
	}
	items := idx.list(ProxyFilter{})
	if len(items) != 3 || items[0].URL != "http://2.2.2.2:80" || items[1].URL != "http://3.3.3.3:80" || items[2].URL != "http://1.1.1.1:80" {
		t.Fatalf("unexpected sorted items: %+v", items)
	}
}

func TestFinishStateDoesNotDoubleBroadcastOnAlive(t *testing.T) {
	p, err := NewPool(NewMemoryCache())
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	p.index.onAlive = func() { calls.Add(1) }
	state := ProxyState{URL: "http://203.0.113.1:8080", IP: "203.0.113.1", Port: 8080, LastCheckedAt: time.Now().UTC()}
	p.cache.Set(state)
	_, isIndexed := p.cache.(*indexedCacheSource)
	p.finishStateIndexed(state, p.configSnapshot(), string(laneForeground), !isIndexed)
	if got := calls.Load(); got != 1 {
		t.Fatalf("onAlive called %d times, want 1", got)
	}
}

func TestResetInvalidatesDemandNeed(t *testing.T) {
	p, err := NewPool(NewMemoryCache())
	if err != nil {
		t.Fatal(err)
	}
	p.needMu.Lock()
	p.needAt = time.Now().UTC()
	p.need = demandNeed{Hot: true}
	p.needMu.Unlock()

	p.Reset()

	p.needMu.Lock()
	at := p.needAt
	p.needMu.Unlock()
	if !at.IsZero() {
		t.Fatal("Reset must invalidate memoized demandNeed")
	}
}

type failOnAllCache struct {
	CacheSource
	allCalls atomic.Int32
}

func (c *failOnAllCache) All() []ProxyState {
	c.allCalls.Add(1)
	return c.CacheSource.All()
}

func TestDemandRevivalsAndModeChecksAvoidCacheAll(t *testing.T) {
	inner := &failOnAllCache{CacheSource: NewMemoryCache()}
	p, err := NewPool(inner)
	if err != nil {
		t.Fatal(err)
	}
	base := time.Now().UTC()
	p.cache.Set(ProxyState{
		URL:           "http://203.0.113.10:8080",
		IP:            "203.0.113.10",
		Port:          8080,
		Location:      "DE",
		IsDead:        true,
		FailReason:    FailTimeout,
		LastCheckedAt: base.Add(-10 * time.Minute),
		ReviveAt:      base.Add(time.Hour),
	})
	_, _ = p.demands.acquireTarget("DE", []string{"DE"}, base, p.configSnapshot(), false, 5)
	p.invalidateNeed()

	before := inner.allCalls.Load()
	p.updateModeState()
	p.refreshStarvedState()
	queued := p.queueDemandRevivals(base)
	after := inner.allCalls.Load()
	if queued != 1 {
		t.Fatalf("queueDemandRevivals queued %d, want 1", queued)
	}
	if after != before {
		t.Fatalf("hot loops called cache.All() %d times, want 0", after-before)
	}
}

func TestServeConnCONNECTPreservesPipelinedBytes(t *testing.T) {
	echoAddr, stopEcho := startEchoServer(t)
	defer stopEcho()

	router := NewRouter(&mockRouterBackend{})
	defer router.Close()

	c, s := net.Pipe()
	defer c.Close()
	done := make(chan error, 1)
	go func() {
		done <- router.ServeConn(context.Background(), s, RoutePolicy{Direct: true})
	}()

	// Send CONNECT headers and payload in a single write to test zero read-ahead loss.
	payload := "CONNECT " + echoAddr + " HTTP/1.1\r\nHost: " + echoAddr + "\r\n\r\nHELLO"
	if _, err := io.WriteString(c, payload); err != nil {
		t.Fatal(err)
	}
	reply := make([]byte, len("HTTP/1.1 200 Connection Established\r\n\r\n"))
	_ = c.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := io.ReadFull(c, reply); err != nil {
		t.Fatalf("read CONNECT reply: %v", err)
	}
	echoed := make([]byte, 5)
	if _, err := io.ReadFull(c, echoed); err != nil {
		t.Fatalf("read pipelined echo: %v", err)
	}
	if string(echoed) != "HELLO" {
		t.Fatalf("got %q, want HELLO", string(echoed))
	}
	c.Close()
	<-done
}

func TestServeConnHTTPHeaderLineBetween4KAnd16K(t *testing.T) {
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if len(r.Header.Get("X-Long")) != 6000 {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		_, _ = io.WriteString(w, "ok")
	}))
	defer target.Close()

	router := NewRouter(&mockRouterBackend{})
	defer router.Close()

	// ~6 KiB header line (> 4096 default bufio buffer, < 16 KiB limit) must succeed.
	c, s := net.Pipe()
	done := make(chan error, 1)
	go func() {
		done <- router.ServeConn(context.Background(), s, RoutePolicy{Direct: true})
	}()
	client := &http.Client{
		Transport: &http.Transport{
			DialContext: func(context.Context, string, string) (net.Conn, error) { return c, nil },
		},
	}
	req, _ := http.NewRequest(http.MethodGet, target.URL, nil)
	req.Header.Set("X-Long", strings.Repeat("a", 6000))
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("6 KiB header failed: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	c.Close()
	<-done
	if resp.StatusCode != http.StatusOK || string(body) != "ok" {
		t.Fatalf("unexpected response: %d %q", resp.StatusCode, string(body))
	}

	// >16 KiB single header line must fail.
	c2, s2 := net.Pipe()
	errCh := make(chan error, 1)
	go func() {
		errCh <- router.ServeConn(context.Background(), s2, RoutePolicy{Direct: true})
	}()
	go func() {
		_, _ = io.WriteString(c2, "GET http://example.com/ HTTP/1.1\r\nHost: example.com\r\nX-Huge: "+strings.Repeat("b", maxHTTPHeaderLine+100)+"\r\n\r\n")
	}()
	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("expected error for >16 KiB single header line")
		}
	case <-time.After(time.Second):
		c2.Close()
		t.Fatal("ServeConn did not reject >16 KiB header line promptly")
	}
	c2.Close()
}
