package proxypool

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Sentinel errors returned by ProxyRouter when no route can be established.
var (
	ErrNoProxy       = errors.New("proxypool: no matching proxy available")
	ErrProxyDisabled = errors.New("proxypool: proxy routing is disabled")
	ErrProxyTimeout  = errors.New("proxypool: proxy selection timed out")
	ErrTargetBlocked = errors.New("proxypool: target blocked by policy")
)

// FallbackMode controls what ProxyRouter does when proxy selection fails or
// every attempt exhausts without reaching the target.
type FallbackMode string

const (
	FallbackFail   FallbackMode = "fail"
	FallbackDirect FallbackMode = "direct"
)

const (
	defaultMaxAttempts = 3
	defaultDialTimeout = 10 * time.Second
	maxCachedTransport = 256
	maxSOCKS4StringLen = 256
	maxHTTPHeaderBytes = 64 << 10
	maxHTTPHeaderLine  = 16 << 10

	// A sticky key whose session ended is never read again, so a lookup
	// alone never drops it. setSticky drops expired entries at most once per
	// stickySweepInterval, and the table holds at most maxStickyEntries.
	stickySweepInterval = time.Minute
	maxStickyEntries    = 65536
)

// SelectRequest describes a proxy selection query against a Backend.
type SelectRequest struct {
	Countries []string
	Exclude   []string
	Limit     int
	Want      int
	Timeout   time.Duration
}

// SelectResult is the outcome of Backend.Select.
type SelectResult struct {
	Proxies  []ProxyInfo
	Direct   bool
	Disabled bool
	TimedOut bool
}

// Backend supplies candidate proxies and receives health feedback from ProxyRouter.
type Backend interface {
	Select(ctx context.Context, req SelectRequest) (SelectResult, error)
	ReportFailure(proxyURL string, reason FailReason, fatal bool)
	ReportSuccess(proxyURL string, latency time.Duration)
}

// poolBackend adapts *ProxyPool to Backend.
type poolBackend struct {
	pool *ProxyPool
}

// AsBackend wraps a *ProxyPool as a Backend for ProxyRouter.
func (p *ProxyPool) AsBackend() Backend {
	return &poolBackend{pool: p}
}

func (b *poolBackend) Select(ctx context.Context, req SelectRequest) (SelectResult, error) {
	res, err := b.pool.Require(ctx, RequireOptions{
		Countries: req.Countries,
		Exclude:   req.Exclude,
		Limit:     req.Limit,
		Want:      req.Want,
		Timeout:   req.Timeout,
	})
	if err != nil {
		return SelectResult{}, err
	}
	return SelectResult{Proxies: res.Proxies, TimedOut: res.TimedOut}, nil
}

func (b *poolBackend) ReportFailure(proxyURL string, reason FailReason, fatal bool) {
	if proxyURL == "" {
		return
	}
	if fatal {
		b.pool.MarkDead(proxyURL, string(reason))
		return
	}
	b.pool.Suspect(proxyURL, reason)
}

func (b *poolBackend) ReportSuccess(_ string, _ time.Duration) {}

// RoutePolicy defines per-request routing preferences and constraints.
type RoutePolicy struct {
	Direct         bool
	Countries      []string
	Fallback       FallbackMode
	MaxAttempts    int
	DialTimeout    time.Duration
	RequireTimeout time.Duration
	Want           int
	StickyKey      string
	StickyTTL      time.Duration
	Avoid          []string
	Guard          func(targetAddr string) error
	DirectDial     func(ctx context.Context, network, addr string) (net.Conn, error)
}

func (p RoutePolicy) normalized() RoutePolicy {
	if p.Fallback == "" {
		p.Fallback = FallbackFail
	}
	if p.MaxAttempts <= 0 {
		p.MaxAttempts = defaultMaxAttempts
	}
	if p.DialTimeout <= 0 {
		p.DialTimeout = defaultDialTimeout
	}
	return p
}

// RouteMeta describes how a connection or HTTP exchange was routed.
type RouteMeta struct {
	ProxyURL string
	Direct   bool
	Attempts int
}

// RouteObserver receives optional lifecycle callbacks for diagnostics and logging.
type RouteObserver struct {
	OnAttempt   func(proxyURL string, attempt int)
	OnSuccess   func(proxyURL string, direct bool, latency time.Duration)
	OnFailure   func(proxyURL string, direct bool, reason FailReason, fatal bool, err error)
	OnBodyFault func(proxyURL string, reason FailReason, err error)
}

// TransportOptions configures ProxyRouter.Transport.
type TransportOptions struct {
	Observer        *RouteObserver
	DirectTransport http.RoundTripper
}

type stickyEntry struct {
	proxyURL  string
	expiresAt time.Time
}

type transportKey struct {
	proxyURL string
	timeout  time.Duration
}

// ProxyRouter routes TCP dials and HTTP requests through a Backend with
// automatic failover, sticky session affinity, and failure reporting.
type ProxyRouter struct {
	backend Backend

	mu            sync.Mutex
	sticky        map[string]stickyEntry
	stickySweptAt time.Time
	transports    map[transportKey]*http.Transport
	defaultDirect *http.Transport
	closed        bool
}

// NewRouter creates a ProxyRouter backed by backend.
func NewRouter(backend Backend) *ProxyRouter {
	return &ProxyRouter{
		backend:    backend,
		sticky:     make(map[string]stickyEntry),
		transports: make(map[transportCacheKey]*http.Transport),
	}
}

type transportCacheKey = transportKey

// Close closes all cached idle HTTP transports held by the router.
func (r *ProxyRouter) Close() {
	r.mu.Lock()
	r.closed = true
	transports := r.transports
	defaultDirect := r.defaultDirect
	r.transports = make(map[transportKey]*http.Transport)
	r.defaultDirect = nil
	r.sticky = make(map[string]stickyEntry)
	r.mu.Unlock()
	for _, tr := range transports {
		tr.CloseIdleConnections()
	}
	if defaultDirect != nil {
		defaultDirect.CloseIdleConnections()
	}
}

func (r *ProxyRouter) sharedDirectTransport() (*http.Transport, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, errors.New("proxypool: router is closed")
	}
	if r.defaultDirect == nil {
		r.defaultDirect = &http.Transport{
			MaxIdleConnsPerHost: 8,
			IdleConnTimeout:     60 * time.Second,
		}
	}
	return r.defaultDirect, nil
}

func (r *ProxyRouter) getSticky(key string) string {
	if key == "" {
		return ""
	}
	now := time.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	entry, ok := r.sticky[key]
	if !ok {
		return ""
	}
	if !entry.expiresAt.IsZero() && now.After(entry.expiresAt) {
		delete(r.sticky, key)
		return ""
	}
	return entry.proxyURL
}

func (r *ProxyRouter) setSticky(key, proxyURL string, ttl time.Duration) {
	if key == "" || proxyURL == "" {
		return
	}
	now := time.Now()
	var expires time.Time
	if ttl > 0 {
		expires = now.Add(ttl)
	}
	r.mu.Lock()
	if !r.closed {
		r.sweepStickyLocked(now)
		r.sticky[key] = stickyEntry{proxyURL: proxyURL, expiresAt: expires}
	}
	r.mu.Unlock()
}

// sweepStickyLocked drops expired sticky entries when the last sweep is
// older than stickySweepInterval, then makes room under maxStickyEntries by
// dropping arbitrary entries: a lost entry costs one session its affinity.
func (r *ProxyRouter) sweepStickyLocked(now time.Time) {
	if now.Sub(r.stickySweptAt) >= stickySweepInterval {
		r.stickySweptAt = now
		for key, entry := range r.sticky {
			if !entry.expiresAt.IsZero() && now.After(entry.expiresAt) {
				delete(r.sticky, key)
			}
		}
	}
	for key := range r.sticky {
		if len(r.sticky) < maxStickyEntries {
			break
		}
		delete(r.sticky, key)
	}
}

func (r *ProxyRouter) evictSticky(key, proxyURL string) {
	if key == "" {
		return
	}
	r.mu.Lock()
	if entry, ok := r.sticky[key]; ok && (proxyURL == "" || entry.proxyURL == proxyURL) {
		delete(r.sticky, key)
	}
	r.mu.Unlock()
}

func (r *ProxyRouter) transportFor(proxyURL string, timeout time.Duration) (*http.Transport, error) {
	key := transportKey{proxyURL: proxyURL, timeout: timeout}
	r.mu.Lock()
	if tr, ok := r.transports[key]; ok {
		r.mu.Unlock()
		return tr, nil
	}
	r.mu.Unlock()

	tr, err := transportForPooled(proxyURL, timeout)
	if err != nil {
		return nil, err
	}

	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		tr.CloseIdleConnections()
		return nil, errors.New("proxypool: router is closed")
	}
	if existing, ok := r.transports[key]; ok {
		r.mu.Unlock()
		tr.CloseIdleConnections()
		return existing, nil
	}
	var evicted []*http.Transport
	if len(r.transports) >= maxCachedTransport {
		for k, old := range r.transports {
			evicted = append(evicted, old)
			delete(r.transports, k)
			if len(r.transports) < maxCachedTransport {
				break
			}
		}
	}
	r.transports[key] = tr
	r.mu.Unlock()
	for _, old := range evicted {
		old.CloseIdleConnections()
	}
	return tr, nil
}

func (r *ProxyRouter) evictTransport(proxyURL string) {
	r.mu.Lock()
	var evicted []*http.Transport
	for k, tr := range r.transports {
		if k.proxyURL == proxyURL {
			evicted = append(evicted, tr)
			delete(r.transports, k)
		}
	}
	r.mu.Unlock()
	for _, tr := range evicted {
		tr.CloseIdleConnections()
	}
}

func isFatalProxyFailure(reason FailReason) bool {
	return reason == FailTLS || reason == FailDNS
}

func containsString(list []string, target string) bool {
	for _, item := range list {
		if item == target {
			return true
		}
	}
	return false
}

func (r *ProxyRouter) nextProxy(ctx context.Context, policy RoutePolicy, exclude []string) (string, error) {
	if sticky := r.getSticky(policy.StickyKey); sticky != "" && !containsString(exclude, sticky) {
		return sticky, nil
	}
	if r.backend == nil {
		return "", ErrNoProxy
	}
	res, err := r.backend.Select(ctx, SelectRequest{
		Countries: policy.Countries,
		Exclude:   exclude,
		Limit:     1,
		Want:      policy.Want,
		Timeout:   policy.RequireTimeout,
	})
	if err != nil {
		return "", err
	}
	if res.Direct {
		return "", nil
	}
	if res.Disabled {
		return "", ErrProxyDisabled
	}
	if res.TimedOut {
		return "", ErrProxyTimeout
	}
	if len(res.Proxies) == 0 || res.Proxies[0].URL == "" {
		return "", ErrNoProxy
	}
	return res.Proxies[0].URL, nil
}

func dialDirect(ctx context.Context, policy RoutePolicy, network, targetAddr string) (net.Conn, error) {
	if policy.DirectDial != nil {
		return policy.DirectDial(ctx, network, targetAddr)
	}
	dialer := &net.Dialer{Timeout: policy.DialTimeout}
	return dialer.DialContext(ctx, network, targetAddr)
}

// DialContext opens a TCP connection to targetAddr according to policy,
// retrying across up to policy.MaxAttempts proxies on failure.
func (r *ProxyRouter) DialContext(ctx context.Context, policy RoutePolicy, network, targetAddr string) (net.Conn, RouteMeta, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	policy = policy.normalized()
	if policy.Guard != nil {
		if err := policy.Guard(targetAddr); err != nil {
			return nil, RouteMeta{}, fmt.Errorf("%w: %w", ErrTargetBlocked, err)
		}
	}
	if policy.Direct {
		conn, err := dialDirect(ctx, policy, network, targetAddr)
		return conn, RouteMeta{Direct: true, Attempts: 1}, err
	}

	exclude := append([]string(nil), policy.Avoid...)
	var lastErr error
	attempts := 0

	for attempts < policy.MaxAttempts {
		if err := ctx.Err(); err != nil {
			return nil, RouteMeta{Attempts: attempts}, err
		}
		proxyURL, err := r.nextProxy(ctx, policy, exclude)
		if err != nil {
			lastErr = err
			break
		}
		// Backend signaled direct (e.g. provider switched to direct).
		if proxyURL == "" {
			conn, derr := dialDirect(ctx, policy, network, targetAddr)
			return conn, RouteMeta{Direct: true, Attempts: attempts + 1}, derr
		}

		attempts++
		start := time.Now()
		conn, dialErr := DialThrough(ctx, proxyURL, targetAddr, policy.DialTimeout)
		if dialErr == nil {
			r.setSticky(policy.StickyKey, proxyURL, policy.StickyTTL)
			if r.backend != nil {
				r.backend.ReportSuccess(proxyURL, time.Since(start))
			}
			return conn, RouteMeta{ProxyURL: proxyURL, Attempts: attempts}, nil
		}

		lastErr = dialErr
		exclude = append(exclude, proxyURL)
		r.evictSticky(policy.StickyKey, proxyURL)
		if ctx.Err() == nil && r.backend != nil {
			reason := classifyError(dialErr)
			r.backend.ReportFailure(proxyURL, reason, isFatalProxyFailure(reason))
		}
	}

	if policy.Fallback == FallbackDirect && ctx.Err() == nil {
		conn, derr := dialDirect(ctx, policy, network, targetAddr)
		return conn, RouteMeta{Direct: true, Attempts: attempts}, derr
	}
	if lastErr == nil {
		lastErr = ErrNoProxy
	}
	return nil, RouteMeta{Attempts: attempts}, lastErr
}

type routerRoundTripper struct {
	router          *ProxyRouter
	policyFn        func(*http.Request) (RoutePolicy, error)
	observer        *RouteObserver
	directTransport http.RoundTripper
	defaultDirect   *http.Transport
}

// Transport returns an http.RoundTripper that resolves RoutePolicy per request,
// retries pre-header proxy-leg failures across distinct proxies, and reports
// post-header body faults as Suspect.
func (r *ProxyRouter) Transport(policyFn func(*http.Request) (RoutePolicy, error), opts *TransportOptions) http.RoundTripper {
	var observer *RouteObserver
	var directTransport http.RoundTripper
	if opts != nil {
		observer = opts.Observer
		directTransport = opts.DirectTransport
	}
	var defaultDirect *http.Transport
	if directTransport == nil {
		defaultDirect, _ = r.sharedDirectTransport()
	}
	return &routerRoundTripper{
		router:          r,
		policyFn:        policyFn,
		observer:        observer,
		directTransport: directTransport,
		defaultDirect:   defaultDirect,
	}
}

func requestTargetAddr(req *http.Request) string {
	host := req.URL.Hostname()
	port := req.URL.Port()
	if port == "" {
		if strings.EqualFold(req.URL.Scheme, "https") {
			port = "443"
		} else {
			port = "80"
		}
	}
	return net.JoinHostPort(host, port)
}

func (rt *routerRoundTripper) doDirect(req *http.Request, policy RoutePolicy) (*http.Response, error) {
	if rt.directTransport != nil {
		return rt.directTransport.RoundTrip(req)
	}
	if policy.DirectDial != nil {
		tr := &http.Transport{
			DisableKeepAlives:     true,
			ResponseHeaderTimeout: policy.DialTimeout,
			TLSHandshakeTimeout:   policy.DialTimeout,
			DialContext:           policy.DirectDial,
		}
		defer tr.CloseIdleConnections()
		return tr.RoundTrip(req)
	}
	if rt.defaultDirect != nil {
		return rt.defaultDirect.RoundTrip(req)
	}
	tr, err := rt.router.sharedDirectTransport()
	if err != nil {
		return nil, err
	}
	return tr.RoundTrip(req)
}

func (rt *routerRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if req == nil || req.URL == nil {
		return nil, errors.New("proxypool: nil request")
	}
	ctx := req.Context()
	var policy RoutePolicy
	if rt.policyFn != nil {
		var err error
		policy, err = rt.policyFn(req)
		if err != nil {
			return nil, err
		}
	}
	policy = policy.normalized()
	if policy.Guard != nil {
		if err := policy.Guard(requestTargetAddr(req)); err != nil {
			return nil, fmt.Errorf("%w: %w", ErrTargetBlocked, err)
		}
	}
	if policy.Direct {
		start := time.Now()
		resp, err := rt.doDirect(req, policy)
		if err != nil {
			if rt.observer != nil && rt.observer.OnFailure != nil {
				rt.observer.OnFailure("", true, classifyError(err), false, err)
			}
			return nil, err
		}
		if rt.observer != nil && rt.observer.OnSuccess != nil {
			rt.observer.OnSuccess("", true, time.Since(start))
		}
		return resp, nil
	}

	exclude := append([]string(nil), policy.Avoid...)
	var lastErr error
	canReplayBody := req.Body == nil || req.Body == http.NoBody || req.GetBody != nil

	for attempt := 0; attempt < policy.MaxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		proxyURL, err := rt.router.nextProxy(ctx, policy, exclude)
		if err != nil {
			lastErr = err
			break
		}
		if proxyURL == "" {
			start := time.Now()
			resp, derr := rt.doDirect(req, policy)
			if derr != nil {
				if rt.observer != nil && rt.observer.OnFailure != nil {
					rt.observer.OnFailure("", true, classifyError(derr), false, derr)
				}
				return nil, derr
			}
			if rt.observer != nil && rt.observer.OnSuccess != nil {
				rt.observer.OnSuccess("", true, time.Since(start))
			}
			return resp, nil
		}

		if attempt > 0 && req.GetBody != nil {
			body, berr := req.GetBody()
			if berr != nil {
				return nil, berr
			}
			req.Body = body
		}

		tr, err := rt.router.transportFor(proxyURL, policy.DialTimeout)
		if err != nil {
			lastErr = err
			exclude = append(exclude, proxyURL)
			if req.Body != nil && req.Body != http.NoBody && !canReplayBody {
				_ = req.Body.Close()
				break
			}
			continue
		}

		if rt.observer != nil && rt.observer.OnAttempt != nil {
			rt.observer.OnAttempt(proxyURL, attempt+1)
		}
		start := time.Now()
		resp, err := tr.RoundTrip(req)
		if err == nil {
			rt.router.setSticky(policy.StickyKey, proxyURL, policy.StickyTTL)
			if rt.router.backend != nil {
				rt.router.backend.ReportSuccess(proxyURL, time.Since(start))
			}
			if rt.observer != nil && rt.observer.OnSuccess != nil {
				rt.observer.OnSuccess(proxyURL, false, time.Since(start))
			}
			resp.Body = &watchedBody{
				ReadCloser: resp.Body,
				ctx:        ctx,
				proxyURL:   proxyURL,
				backend:    rt.router.backend,
				observer:   rt.observer,
			}
			return resp, nil
		}

		lastErr = err
		exclude = append(exclude, proxyURL)
		rt.router.evictSticky(policy.StickyKey, proxyURL)
		rt.router.evictTransport(proxyURL)

		if ctx.Err() == nil {
			reason := classifyError(err)
			fatal := isFatalProxyFailure(reason)
			if rt.router.backend != nil {
				rt.router.backend.ReportFailure(proxyURL, reason, fatal)
			}
			if rt.observer != nil && rt.observer.OnFailure != nil {
				rt.observer.OnFailure(proxyURL, false, reason, fatal, err)
			}
		}
		if !canReplayBody {
			break
		}
	}

	if policy.Fallback == FallbackDirect && ctx.Err() == nil && canReplayBody {
		if req.GetBody != nil {
			body, berr := req.GetBody()
			if berr != nil {
				return nil, berr
			}
			req.Body = body
		}
		start := time.Now()
		resp, derr := rt.doDirect(req, policy)
		if derr != nil {
			if rt.observer != nil && rt.observer.OnFailure != nil {
				rt.observer.OnFailure("", true, classifyError(derr), false, derr)
			}
			return nil, derr
		}
		if rt.observer != nil && rt.observer.OnSuccess != nil {
			rt.observer.OnSuccess("", true, time.Since(start))
		}
		return resp, nil
	}
	if lastErr == nil {
		lastErr = ErrNoProxy
	}
	if req.Body != nil && req.Body != http.NoBody && canReplayBody {
		_ = req.Body.Close()
	}
	return nil, lastErr
}

type watchedBody struct {
	io.ReadCloser
	ctx      context.Context
	proxyURL string
	backend  Backend
	observer *RouteObserver
	reported bool
}

func (w *watchedBody) Read(p []byte) (int, error) {
	n, err := w.ReadCloser.Read(p)
	if err != nil && !errors.Is(err, io.EOF) && !w.reported && w.ctx.Err() == nil {
		reason := classifyError(err)
		if reason == FailEOF || reason == FailRefused || reason == FailTimeout {
			w.reported = true
			if w.backend != nil {
				w.backend.ReportFailure(w.proxyURL, reason, false)
			}
			if w.observer != nil && w.observer.OnBodyFault != nil {
				w.observer.OnBodyFault(w.proxyURL, reason, err)
			}
		}
	}
	return n, err
}

// ServeConn handles a single proxy client connection (SOCKS5, SOCKS4/4a,
// HTTP CONNECT, or plain HTTP) without opening any listening port.
func (r *ProxyRouter) ServeConn(ctx context.Context, conn net.Conn, policy RoutePolicy) error {
	defer conn.Close()
	if ctx == nil {
		ctx = context.Background()
	}
	reader := bufio.NewReader(conn)
	first, err := reader.Peek(1)
	if err != nil {
		if errors.Is(err, io.EOF) {
			return nil
		}
		return err
	}
	switch first[0] {
	case 0x05:
		return r.serveSOCKS5(ctx, conn, reader, policy)
	case 0x04:
		return r.serveSOCKS4(ctx, conn, reader, policy)
	default:
		return r.serveHTTPProxy(ctx, conn, reader, policy)
	}
}

func (r *ProxyRouter) serveSOCKS5(ctx context.Context, conn net.Conn, reader *bufio.Reader, policy RoutePolicy) error {
	var hdr [2]byte
	if _, err := io.ReadFull(reader, hdr[:]); err != nil {
		return err
	}
	if hdr[0] != 0x05 {
		return fmt.Errorf("socks5 bad version 0x%02x", hdr[0])
	}
	methods := make([]byte, int(hdr[1]))
	if _, err := io.ReadFull(reader, methods); err != nil {
		return err
	}
	hasNoAuth := false
	for _, m := range methods {
		if m == 0x00 {
			hasNoAuth = true
			break
		}
	}
	if !hasNoAuth {
		_, _ = conn.Write([]byte{0x05, 0xFF})
		return errors.New("socks5 no acceptable auth method")
	}
	if _, err := conn.Write([]byte{0x05, 0x00}); err != nil {
		return err
	}

	var reqHdr [4]byte
	if _, err := io.ReadFull(reader, reqHdr[:]); err != nil {
		return err
	}
	if reqHdr[0] != 0x05 || reqHdr[1] != 0x01 {
		_, _ = conn.Write([]byte{0x05, 0x07, 0x00, 0x01, 0, 0, 0, 0, 0, 0})
		return fmt.Errorf("socks5 unsupported command 0x%02x", reqHdr[1])
	}

	var host string
	switch reqHdr[3] {
	case 0x01:
		var ip [4]byte
		if _, err := io.ReadFull(reader, ip[:]); err != nil {
			return err
		}
		host = net.IP(ip[:]).String()
	case 0x04:
		var ip [16]byte
		if _, err := io.ReadFull(reader, ip[:]); err != nil {
			return err
		}
		host = net.IP(ip[:]).String()
	case 0x03:
		ln, err := reader.ReadByte()
		if err != nil {
			return err
		}
		domain := make([]byte, int(ln))
		if _, err := io.ReadFull(reader, domain); err != nil {
			return err
		}
		host = string(domain)
	default:
		_, _ = conn.Write([]byte{0x05, 0x08, 0x00, 0x01, 0, 0, 0, 0, 0, 0})
		return fmt.Errorf("socks5 unsupported atyp 0x%02x", reqHdr[3])
	}

	var portBuf [2]byte
	if _, err := io.ReadFull(reader, portBuf[:]); err != nil {
		return err
	}
	port := int(binary.BigEndian.Uint16(portBuf[:]))
	target := net.JoinHostPort(host, strconv.Itoa(port))

	upstream, _, err := r.DialContext(ctx, policy, "tcp", target)
	if err != nil {
		replyCode := byte(0x04) // host unreachable
		if errors.Is(err, ErrTargetBlocked) {
			replyCode = 0x02 // connection not allowed by ruleset
		}
		_, _ = conn.Write([]byte{0x05, replyCode, 0x00, 0x01, 0, 0, 0, 0, 0, 0})
		return err
	}
	defer upstream.Close()
	if _, err := conn.Write([]byte{0x05, 0x00, 0x00, 0x01, 0, 0, 0, 0, 0, 0}); err != nil {
		return err
	}
	return pipeConnWithReader(ctx, conn, reader, upstream)
}

func readCString(reader *bufio.Reader, maxLen int) (string, error) {
	buf := make([]byte, 0, min(64, maxLen))
	for {
		b, err := reader.ReadByte()
		if err != nil {
			return "", err
		}
		if b == 0x00 {
			return string(buf), nil
		}
		if len(buf) >= maxLen {
			return "", fmt.Errorf("socks4 string exceeds %d bytes", maxLen)
		}
		buf = append(buf, b)
	}
}

func readBoundedHTTPRequest(reader *bufio.Reader, maxHeaderBytes, maxLineBytes int) (*http.Request, error) {
	var header bytes.Buffer
	for {
		lineLen := 0
		for {
			chunk, isPrefix, err := reader.ReadLine()
			if err != nil {
				return nil, err
			}
			lineLen += len(chunk)
			if lineLen > maxLineBytes {
				return nil, errors.New("http request header line too large")
			}
			if header.Len()+len(chunk)+2 > maxHeaderBytes {
				return nil, errors.New("http request headers too large")
			}
			header.Write(chunk)
			if !isPrefix {
				break
			}
		}
		header.WriteString("\r\n")
		if lineLen == 0 {
			break
		}
	}
	req, err := http.ReadRequest(bufio.NewReader(bytes.NewReader(header.Bytes())))
	if err != nil {
		return nil, err
	}
	if req.Method != http.MethodConnect && (req.ContentLength != 0 || len(req.TransferEncoding) > 0) {
		return http.ReadRequest(bufio.NewReader(io.MultiReader(bytes.NewReader(header.Bytes()), reader)))
	}
	return req, nil
}

func (r *ProxyRouter) serveSOCKS4(ctx context.Context, conn net.Conn, reader *bufio.Reader, policy RoutePolicy) error {
	var hdr [8]byte
	if _, err := io.ReadFull(reader, hdr[:]); err != nil {
		return err
	}
	if hdr[0] != 0x04 || hdr[1] != 0x01 {
		_, _ = conn.Write([]byte{0x00, 0x5B, 0, 0, 0, 0, 0, 0})
		return fmt.Errorf("socks4 unsupported command 0x%02x", hdr[1])
	}
	port := int(binary.BigEndian.Uint16(hdr[2:4]))
	// Drain bounded null-terminated userid.
	if _, err := readCString(reader, maxSOCKS4StringLen); err != nil {
		return err
	}
	var host string
	if hdr[4] == 0 && hdr[5] == 0 && hdr[6] == 0 && hdr[7] != 0 {
		domain, err := readCString(reader, maxSOCKS4StringLen)
		if err != nil {
			return err
		}
		host = domain
	} else {
		host = net.IP(hdr[4:8]).String()
	}
	target := net.JoinHostPort(host, strconv.Itoa(port))
	upstream, _, err := r.DialContext(ctx, policy, "tcp", target)
	if err != nil {
		_, _ = conn.Write([]byte{0x00, 0x5B, 0, 0, 0, 0, 0, 0})
		return err
	}
	defer upstream.Close()
	if _, err := conn.Write([]byte{0x00, 0x5A, 0, 0, 0, 0, 0, 0}); err != nil {
		return err
	}
	return pipeConnWithReader(ctx, conn, reader, upstream)
}

func (r *ProxyRouter) serveHTTPProxy(ctx context.Context, conn net.Conn, reader *bufio.Reader, policy RoutePolicy) error {
	req, err := readBoundedHTTPRequest(reader, maxHTTPHeaderBytes, maxHTTPHeaderLine)
	if err != nil {
		return err
	}
	if req.Method == http.MethodConnect {
		upstream, _, err := r.DialContext(ctx, policy, "tcp", req.Host)
		if err != nil {
			status := "502 Bad Gateway"
			if errors.Is(err, ErrTargetBlocked) {
				status = "403 Forbidden"
			}
			_, _ = io.WriteString(conn, "HTTP/1.1 "+status+"\r\nConnection: close\r\n\r\n")
			return err
		}
		defer upstream.Close()
		if _, err := io.WriteString(conn, "HTTP/1.1 200 Connection Established\r\n\r\n"); err != nil {
			return err
		}
		return pipeConnWithReader(ctx, conn, reader, upstream)
	}

	req = req.WithContext(ctx)
	req.RequestURI = ""
	if req.URL.Scheme == "" {
		req.URL.Scheme = "http"
	}
	if req.URL.Host == "" {
		req.URL.Host = req.Host
	}
	req.Header.Del("Proxy-Connection")
	req.Header.Del("Proxy-Authorization")

	tr := r.Transport(func(*http.Request) (RoutePolicy, error) {
		return policy, nil
	}, nil)
	resp, err := tr.RoundTrip(req)
	if err != nil {
		status := "502 Bad Gateway"
		if errors.Is(err, ErrTargetBlocked) {
			status = "403 Forbidden"
		}
		_, _ = io.WriteString(conn, "HTTP/1.1 "+status+"\r\nConnection: close\r\n\r\n")
		return err
	}
	defer resp.Body.Close()
	return resp.Write(conn)
}

func pipeConnWithReader(ctx context.Context, client net.Conn, reader *bufio.Reader, upstream net.Conn) error {
	if ctx != nil && ctx.Done() != nil {
		stop := context.AfterFunc(ctx, func() {
			_ = client.Close()
			_ = upstream.Close()
		})
		defer stop()
	}
	if n := reader.Buffered(); n > 0 {
		pending := make([]byte, n)
		if _, err := io.ReadFull(reader, pending); err != nil {
			return err
		}
		if _, err := upstream.Write(pending); err != nil {
			return err
		}
	}
	var wg sync.WaitGroup
	wg.Add(2)
	copyHalf := func(dst, src net.Conn) {
		defer wg.Done()
		_, _ = io.Copy(dst, src)
		if cw, ok := dst.(interface{ CloseWrite() error }); ok {
			_ = cw.CloseWrite()
		} else {
			_ = dst.Close()
		}
	}
	go copyHalf(upstream, client)
	go copyHalf(client, upstream)
	wg.Wait()
	return nil
}
