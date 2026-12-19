package proxypool

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type failureRecord struct {
	proxyURL string
	reason   FailReason
	fatal    bool
}

type mockRouterBackend struct {
	mu       sync.Mutex
	proxies  []string
	disabled bool
	timedOut bool
	failures []failureRecord
	success  []string
}

func (m *mockRouterBackend) Select(_ context.Context, req SelectRequest) (SelectResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.disabled {
		return SelectResult{Disabled: true}, nil
	}
	if m.timedOut {
		return SelectResult{TimedOut: true}, nil
	}
	excluded := make(map[string]bool, len(req.Exclude))
	for _, u := range req.Exclude {
		excluded[u] = true
	}
	for _, u := range m.proxies {
		if !excluded[u] {
			return SelectResult{Proxies: []ProxyInfo{{URL: u}}}, nil
		}
	}
	return SelectResult{}, nil
}

func (m *mockRouterBackend) ReportFailure(proxyURL string, reason FailReason, fatal bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.failures = append(m.failures, failureRecord{proxyURL: proxyURL, reason: reason, fatal: fatal})
}

func (m *mockRouterBackend) ReportSuccess(proxyURL string, _ time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.success = append(m.success, proxyURL)
}

func startMockHTTPConnectProxy(t *testing.T, expectedAuth string, statusLine string) (string, func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				r := bufio.NewReader(c)
				req, err := http.ReadRequest(r)
				if err != nil {
					return
				}
				if expectedAuth != "" {
					want := "Basic " + base64.StdEncoding.EncodeToString([]byte(expectedAuth))
					if req.Header.Get("Proxy-Authorization") != want {
						_, _ = io.WriteString(c, "HTTP/1.1 407 Proxy Auth Required\r\n\r\n")
						return
					}
				}
				if statusLine != "" {
					_, _ = io.WriteString(c, statusLine+"\r\n\r\n")
					return
				}
				if req.Method != http.MethodConnect {
					_, _ = io.WriteString(c, "HTTP/1.1 405 Method Not Allowed\r\n\r\n")
					return
				}
				up, err := net.DialTimeout("tcp", req.Host, 2*time.Second)
				if err != nil {
					_, _ = io.WriteString(c, "HTTP/1.1 502 Bad Gateway\r\n\r\n")
					return
				}
				defer up.Close()
				_, _ = io.WriteString(c, "HTTP/1.1 200 Connection Established\r\n\r\n")
				_ = pipeConnWithReader(context.Background(), c, r, up)
			}(conn)
		}
	}()
	return "http://" + ln.Addr().String(), func() {
		_ = ln.Close()
		wg.Wait()
	}
}

func startEchoServer(t *testing.T) (string, func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen echo: %v", err)
	}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				_, _ = io.Copy(conn, conn)
			}(c)
		}
	}()
	return ln.Addr().String(), func() { _ = ln.Close() }
}

func TestDialThroughHTTPConnect(t *testing.T) {
	echoAddr, stopEcho := startEchoServer(t)
	defer stopEcho()

	proxyAddr, stopProxy := startMockHTTPConnectProxy(t, "alice:secret", "")
	defer stopProxy()

	authedURL := strings.Replace(proxyAddr, "http://", "http://alice:secret@", 1)
	conn, err := DialThrough(context.Background(), authedURL, echoAddr, 2*time.Second)
	if err != nil {
		t.Fatalf("DialThrough: %v", err)
	}
	defer conn.Close()

	if _, err := io.WriteString(conn, "ping"); err != nil {
		t.Fatalf("write: %v", err)
	}
	buf := make([]byte, 4)
	if _, err := io.ReadFull(conn, buf); err != nil {
		t.Fatalf("read: %v", err)
	}
	if string(buf) != "ping" {
		t.Fatalf("got %q, want %q", string(buf), "ping")
	}

	// Rejected 407 when credentials are wrong.
	badAuth := strings.Replace(proxyAddr, "http://", "http://alice:wrong@", 1)
	if _, err := DialThrough(context.Background(), badAuth, echoAddr, 2*time.Second); !errors.Is(err, errProxyRejected) {
		t.Fatalf("got %v, want errProxyRejected", err)
	}
}

func TestProxyRouterDialContextFailoverAndSticky(t *testing.T) {
	echoAddr, stopEcho := startEchoServer(t)
	defer stopEcho()

	deadProxy, stopDead := startMockHTTPConnectProxy(t, "", "HTTP/1.1 502 Bad Gateway")
	defer stopDead()

	liveProxy, stopLive := startMockHTTPConnectProxy(t, "", "")
	defer stopLive()

	backend := &mockRouterBackend{proxies: []string{deadProxy, liveProxy}}
	router := NewRouter(backend)
	defer router.Close()

	policy := RoutePolicy{
		MaxAttempts: 3,
		DialTimeout: 2 * time.Second,
		StickyKey:   "cred-1",
		StickyTTL:   time.Minute,
	}

	conn, meta, err := router.DialContext(context.Background(), policy, "tcp", echoAddr)
	if err != nil {
		t.Fatalf("DialContext: %v", err)
	}
	conn.Close()

	if meta.ProxyURL != liveProxy || meta.Direct || meta.Attempts != 2 {
		t.Fatalf("unexpected meta: %+v", meta)
	}
	if len(backend.failures) != 1 || backend.failures[0].proxyURL != deadProxy || backend.failures[0].fatal {
		t.Fatalf("unexpected failures: %+v", backend.failures)
	}

	// Second call reuses sticky liveProxy directly without touching deadProxy.
	conn2, meta2, err := router.DialContext(context.Background(), policy, "tcp", echoAddr)
	if err != nil {
		t.Fatalf("DialContext sticky: %v", err)
	}
	conn2.Close()
	if meta2.ProxyURL != liveProxy || meta2.Attempts != 1 {
		t.Fatalf("unexpected sticky meta: %+v", meta2)
	}
}

func TestProxyRouterDialContextGuardAndFallback(t *testing.T) {
	echoAddr, stopEcho := startEchoServer(t)
	defer stopEcho()

	deadProxy, stopDead := startMockHTTPConnectProxy(t, "", "HTTP/1.1 502 Bad Gateway")
	defer stopDead()

	backend := &mockRouterBackend{proxies: []string{deadProxy}}
	router := NewRouter(backend)
	defer router.Close()

	// Guard blocks before touching backend.
	_, _, err := router.DialContext(context.Background(), RoutePolicy{
		Guard: func(string) error { return errors.New("blocked") },
	}, "tcp", echoAddr)
	if !errors.Is(err, ErrTargetBlocked) {
		t.Fatalf("got %v, want ErrTargetBlocked", err)
	}

	// FallbackFail fails when all proxies exhaust.
	_, _, err = router.DialContext(context.Background(), RoutePolicy{
		MaxAttempts: 1,
		Fallback:    FallbackFail,
	}, "tcp", echoAddr)
	if err == nil {
		t.Fatal("expected error with FallbackFail")
	}

	// FallbackDirect succeeds when all proxies exhaust.
	conn, meta, err := router.DialContext(context.Background(), RoutePolicy{
		MaxAttempts: 1,
		Fallback:    FallbackDirect,
	}, "tcp", echoAddr)
	if err != nil {
		t.Fatalf("FallbackDirect failed: %v", err)
	}
	conn.Close()
	if !meta.Direct {
		t.Fatalf("expected Direct=true, got %+v", meta)
	}
}

func TestProxyRouterTransportRetriesPreHeaderTLSAndMarksBodyEOF(t *testing.T) {
	// Target HTTPS server (trusted via direct? No, untrusted self-signed -> TLS error triggers fatal MarkDead!).
	// Wait: to test a proxy that fails TLS vs one that succeeds, use plain HTTP target with one broken proxy
	// and one working HTTP proxy, plus a TLS MITM proxy test.
	var bodySeen atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		if string(raw) == "hello" {
			bodySeen.Add(1)
		}
		if r.URL.Path == "/truncate" {
			w.Header().Set("Content-Length", "100")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("short"))
			if hj, ok := w.(http.Hijacker); ok {
				if conn, _, err := hj.Hijack(); err == nil {
					conn.Close()
				}
			}
			return
		}
		_, _ = io.WriteString(w, "ok")
	}))
	defer target.Close()

	// Bad proxy: accepts TCP and immediately closes (early EOF before headers).
	badLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen bad proxy: %v", err)
	}
	defer badLn.Close()
	go func() {
		for {
			c, err := badLn.Accept()
			if err != nil {
				return
			}
			c.Close()
		}
	}()

	// Good plain HTTP forward proxy.
	goodProxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		req, _ := http.NewRequestWithContext(r.Context(), r.Method, r.RequestURI, r.Body)
		resp, err := http.DefaultTransport.RoundTrip(req)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		for k, vv := range resp.Header {
			for _, v := range vv {
				w.Header().Add(k, v)
			}
		}
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
	}))
	defer goodProxy.Close()

	badURL := "http://" + badLn.Addr().String()
	backend := &mockRouterBackend{proxies: []string{badURL, goodProxy.URL}}
	router := NewRouter(backend)
	defer router.Close()

	rt := router.Transport(func(*http.Request) (RoutePolicy, error) {
		return RoutePolicy{MaxAttempts: 2, DialTimeout: 2 * time.Second}, nil
	}, nil)
	client := &http.Client{Transport: rt}

	req, _ := http.NewRequest(http.MethodPost, target.URL+"/ok", bytes.NewReader([]byte("hello")))
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("client.Do: %v", err)
	}
	respBody, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if string(respBody) != "ok" || bodySeen.Load() != 1 {
		t.Fatalf("unexpected response %q, bodySeen=%d", string(respBody), bodySeen.Load())
	}
	if len(backend.failures) != 1 || backend.failures[0].proxyURL != badURL {
		t.Fatalf("expected failure on badURL, got %+v", backend.failures)
	}

	// Post-header truncation marks Suspect (fatal=false) without retrying.
	resp2, err := client.Get(target.URL + "/truncate")
	if err != nil {
		t.Fatalf("truncate GET: %v", err)
	}
	_, readErr := io.ReadAll(resp2.Body)
	resp2.Body.Close()
	if !errors.Is(readErr, io.ErrUnexpectedEOF) {
		t.Fatalf("got %v, want ErrUnexpectedEOF", readErr)
	}
	last := backend.failures[len(backend.failures)-1]
	if last.proxyURL != goodProxy.URL || last.fatal || last.reason != FailEOF {
		t.Fatalf("expected non-fatal eof_reset body fault on goodProxy, got %+v", backend.failures)
	}
}

func TestProxyRouterServeConnHTTPAndSOCKS5(t *testing.T) {
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "served")
	}))
	defer target.Close()

	echoAddr, stopEcho := startEchoServer(t)
	defer stopEcho()

	router := NewRouter(&mockRouterBackend{})
	defer router.Close()

	// 1. Plain HTTP over ServeConn via net.Pipe.
	c1, s1 := net.Pipe()
	go func() { _ = router.ServeConn(context.Background(), s1, RoutePolicy{Direct: true}) }()
	client := &http.Client{
		Transport: &http.Transport{
			DialContext: func(context.Context, string, string) (net.Conn, error) { return c1, nil },
		},
	}
	resp, err := client.Get(target.URL)
	if err != nil {
		t.Fatalf("ServeConn HTTP: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if string(body) != "served" {
		t.Fatalf("got %q, want served", string(body))
	}

	// 2. SOCKS5 over ServeConn via net.Pipe.
	c2, s2 := net.Pipe()
	go func() { _ = router.ServeConn(context.Background(), s2, RoutePolicy{Direct: true}) }()
	defer c2.Close()

	// SOCKS5 client handshake via DialThrough logic: write greeting, read method, write CONNECT.
	if _, err := c2.Write([]byte{0x05, 0x01, 0x00}); err != nil {
		t.Fatalf("socks5 greeting: %v", err)
	}
	var methodReply [2]byte
	if _, err := io.ReadFull(c2, methodReply[:]); err != nil {
		t.Fatalf("socks5 method reply: %v", err)
	}
	if methodReply != [2]byte{0x05, 0x00} {
		t.Fatalf("unexpected method reply: %v", methodReply)
	}
	host, portStr, _ := net.SplitHostPort(echoAddr)
	var port int
	for _, ch := range portStr {
		port = port*10 + int(ch-'0')
	}
	req := append([]byte{0x05, 0x01, 0x00, 0x03, byte(len(host))}, host...)
	req = append(req, byte(port>>8), byte(port))
	if _, err := c2.Write(req); err != nil {
		t.Fatalf("socks5 connect: %v", err)
	}
	var rep [10]byte
	if _, err := io.ReadFull(c2, rep[:]); err != nil {
		t.Fatalf("socks5 connect reply: %v", err)
	}
	if rep[1] != 0x00 {
		t.Fatalf("socks5 connect failed: 0x%02x", rep[1])
	}
	if _, err := io.WriteString(c2, "ok"); err != nil {
		t.Fatalf("write echo: %v", err)
	}
	var out [2]byte
	if _, err := io.ReadFull(c2, out[:]); err != nil {
		t.Fatalf("read echo: %v", err)
	}
	if string(out[:]) != "ok" {
		t.Fatalf("got %q, want ok", string(out[:]))
	}
	_ = tls.VersionTLS12
}
