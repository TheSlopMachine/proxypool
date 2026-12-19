package proxypool

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/base64"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"syscall"
	"time"
)

type dialControlFunc func(network, address string, c syscall.RawConn) error

// parsedProxy carries the dial-relevant parts of a normalized proxy URL.
type parsedProxy struct {
	canonical string
	scheme    string
	host      string
	port      int
	username  string
	password  string
	hasAuth   bool
}

// parseProxyURL normalizes raw and splits out scheme, address, and credentials.
func parseProxyURL(raw string) (parsedProxy, error) {
	ep, err := normalizeProxyURL(raw)
	if err != nil {
		return parsedProxy{}, err
	}
	u, err := url.Parse(ep.Canonical)
	if err != nil {
		return parsedProxy{}, err
	}
	p := parsedProxy{canonical: ep.Canonical, scheme: u.Scheme, host: ep.Host, port: ep.Port}
	if u.User != nil {
		p.username = u.User.Username()
		p.password, _ = u.User.Password()
		p.hasAuth = true
	}
	return p, nil
}

// address returns the TCP dial address of the proxy itself.
func (p parsedProxy) address() string {
	return net.JoinHostPort(p.host, strconv.Itoa(p.port))
}

// TransportFor builds an HTTP transport routing through the given proxy URL.
// Supported schemes: http, https, socks4 (socks4a canonicalizes to socks4),
// socks5. Credentials embedded as userinfo apply to every scheme.
//
// Every network phase is bounded by timeout: TCP connect (Dialer.Timeout),
// TLS handshake (TLSHandshakeTimeout), first response byte
// (ResponseHeaderTimeout), and the SOCKS greeting/CONNECT exchange (absolute
// conn deadline in dialContext). This closes the hang where a proxy accepts
// TCP then stalls forever — previously severing the host network (WireGuard
// flap) was the only thing that unblocked parked workers.
func TransportFor(proxyURL string, timeout time.Duration) (*http.Transport, error) {
	return transportFor(proxyURL, timeout, true, nil)
}

// transportForPooled builds a keep-alive-enabled HTTP transport for ProxyRouter.
func transportForPooled(proxyURL string, timeout time.Duration) (*http.Transport, error) {
	return transportFor(proxyURL, timeout, false, nil)
}

func transportFor(proxyURL string, timeout time.Duration, disableKeepAlives bool, control dialControlFunc) (*http.Transport, error) {
	p, err := parseProxyURL(proxyURL)
	if err != nil {
		return nil, err
	}
	transport := &http.Transport{
		DisableKeepAlives:     disableKeepAlives,
		MaxIdleConnsPerHost:   8,
		IdleConnTimeout:       60 * time.Second,
		ResponseHeaderTimeout: timeout,
		TLSHandshakeTimeout:   timeout,
		DialContext: (&net.Dialer{
			Timeout: timeout,
			Control: control,
		}).DialContext,
	}
	switch p.scheme {
	// Exhaustive over the supported schemes (parseProxyURL rejects the rest,
	// so default is unreachable defense).
	case "http", "https":
		parsed, err := url.Parse(p.canonical)
		if err != nil {
			return nil, fmt.Errorf("invalid proxy URL: %w", err)
		}
		transport.Proxy = http.ProxyURL(parsed)
	case "socks4", "socks5":
		transport.Proxy = nil
		transport.DialContext = p.dialContext(timeout, control)
	default:
		return nil, fmt.Errorf("unsupported proxy URL %q", redactProxyURL(proxyURL))
	}
	return transport, nil
}

// DialThrough opens a TCP tunnel to targetAddr ("host:port") through proxyURL.
// Supported schemes: http, https (CONNECT), socks4 (socks4a), and socks5.
// Every handshake phase is bounded by timeout (and ctx deadline if sooner);
// the connection deadline is cleared before returning.
func DialThrough(ctx context.Context, proxyURL, targetAddr string, timeout time.Duration) (net.Conn, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	p, err := parseProxyURL(proxyURL)
	if err != nil {
		return nil, err
	}
	if _, _, err := parseTarget(targetAddr); err != nil {
		return nil, err
	}
	effective := effectiveTimeout(ctx, timeout)
	switch p.scheme {
	case "http", "https":
		return p.dialHTTPConnectWithControl(ctx, targetAddr, effective, nil)
	case "socks5":
		return p.dialSOCKS5WithControl(ctx, targetAddr, effective, nil)
	case "socks4":
		return p.dialSOCKS4WithControl(ctx, targetAddr, effective, nil)
	default:
		return nil, fmt.Errorf("unsupported proxy URL %q", redactProxyURL(proxyURL))
	}
}

// dialHTTPConnect opens a CONNECT tunnel through an http or https proxy.
func (p parsedProxy) dialHTTPConnect(ctx context.Context, targetAddr string, timeout time.Duration) (net.Conn, error) {
	return p.dialHTTPConnectWithControl(ctx, targetAddr, timeout, nil)
}

func (p parsedProxy) dialHTTPConnectWithControl(ctx context.Context, targetAddr string, timeout time.Duration, control dialControlFunc) (net.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if _, _, err := parseTarget(targetAddr); err != nil {
		return nil, err
	}
	dialer := &net.Dialer{Timeout: timeout, Control: control}
	raw, err := dialer.DialContext(ctx, "tcp", p.address())
	if err != nil {
		return nil, err
	}
	conn := raw
	fail := func(err error) (net.Conn, error) {
		conn.Close()
		return nil, err
	}
	if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
		return fail(err)
	}
	if p.scheme == "https" {
		tlsConn := tls.Client(raw, &tls.Config{ServerName: p.host, MinVersion: tls.VersionTLS12})
		if err := tlsConn.HandshakeContext(ctx); err != nil {
			return fail(err)
		}
		conn = tlsConn
	}

	req := "CONNECT " + targetAddr + " HTTP/1.1\r\nHost: " + targetAddr + "\r\n"
	if p.hasAuth {
		credentials := base64.StdEncoding.EncodeToString([]byte(p.username + ":" + p.password))
		req += "Proxy-Authorization: Basic " + credentials + "\r\n"
	}
	req += "Proxy-Connection: close\r\n\r\n"
	if _, err := io.WriteString(conn, req); err != nil {
		return fail(err)
	}

	reader := bufio.NewReaderSize(conn, 1024)
	statusLine, err := reader.ReadString('\n')
	if err != nil && len(statusLine) == 0 {
		return fail(err)
	}
	if !is2xxResponse([]byte(statusLine)) {
		trimmed := strings.TrimSpace(statusLine)
		if trimmed == "" {
			return fail(io.ErrUnexpectedEOF)
		}
		return fail(&checkError{
			Phase:  "handshake",
			Reason: FailRejected,
			Err:    fmt.Errorf("%w: CONNECT reply %q", errProxyRejected, trimmed),
		})
	}
	// Drain remaining response headers up to the blank line (bounded to 16 KiB).
	const maxConnectHeaders = 16 << 10
	readBytes := len(statusLine)
	for {
		line, readErr := reader.ReadString('\n')
		readBytes += len(line)
		if readBytes > maxConnectHeaders {
			return fail(fmt.Errorf("connect response headers too large"))
		}
		if strings.TrimRight(line, "\r\n") == "" {
			break
		}
		if readErr != nil {
			return fail(readErr)
		}
	}
	_ = conn.SetDeadline(time.Time{})
	if reader.Buffered() > 0 {
		return &bufferedConn{Conn: conn, reader: reader}, nil
	}
	return conn, nil
}

type bufferedConn struct {
	net.Conn
	reader *bufio.Reader
}

func (c *bufferedConn) Read(p []byte) (int, error) {
	if c.reader != nil {
		if c.reader.Buffered() > 0 {
			return c.reader.Read(p)
		}
		c.reader = nil
	}
	return c.Conn.Read(p)
}

// dialContext returns a DialContext func tunneling through the SOCKS proxy.
// It honors ctx cancellation (from http.Client.Timeout) and enforces an
// absolute conn deadline over the whole handshake so tarpits that accept TCP
// but never answer fail within timeout instead of parking a worker forever.
func (p parsedProxy) dialContext(timeout time.Duration, control dialControlFunc) func(context.Context, string, string) (net.Conn, error) {
	// _ string is the network ("tcp"): required by http.Transport's
	// DialContext signature; SOCKS always dials tcp.
	return func(ctx context.Context, _ string, target string) (net.Conn, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		effective := effectiveTimeout(ctx, timeout)
		if p.scheme == "socks5" {
			return p.dialSOCKS5WithControl(ctx, target, effective, control)
		}
		return p.dialSOCKS4WithControl(ctx, target, effective, control)
	}
}

// effectiveTimeout returns the sooner of the configured timeout and the
// remaining request-context deadline (set by http.Client.Timeout). This lets
// Client.Timeout actually bound the custom SOCKS dial instead of being
// silently ignored.
func effectiveTimeout(ctx context.Context, timeout time.Duration) time.Duration {
	if deadline, ok := ctx.Deadline(); ok {
		if remaining := time.Until(deadline); remaining < timeout {
			if remaining <= 0 {
				return time.Millisecond
			}
			return remaining
		}
	}
	return timeout
}

// parseTarget splits a "host:port" dial target with port range validation,
// shared by the SOCKS4/5 handshakes.
func parseTarget(target string) (host string, port int, err error) {
	host, portStr, err := net.SplitHostPort(target)
	if err != nil {
		return "", 0, fmt.Errorf("invalid target %q: %w", target, err)
	}
	if host == "" {
		return "", 0, fmt.Errorf("invalid target %q: empty host", target)
	}
	for i := range len(host) {
		b := host[i]
		if b <= 0x20 || b == 0x7f || b == '@' || b == '/' || b == '\\' || b == '?' || b == '#' {
			return "", 0, fmt.Errorf("invalid target host %q", host)
		}
	}
	port, err = strconv.Atoi(portStr)
	if err != nil || port <= 0 || port > 65535 {
		return "", 0, fmt.Errorf("invalid target port: %s", portStr)
	}
	return host, port, nil
}

// dialSOCKS5 opens target through the SOCKS5 proxy (RFC 1928), with optional
// username/password authentication (RFC 1929). The entire exchange runs
// under an absolute conn deadline derived from timeout, so half-open
// proxies fail fast. Deadline is cleared before returning a usable conn.
func (p parsedProxy) dialSOCKS5(ctx context.Context, target string, timeout time.Duration) (net.Conn, error) {
	return p.dialSOCKS5WithControl(ctx, target, timeout, nil)
}

func (p parsedProxy) dialSOCKS5WithControl(ctx context.Context, target string, timeout time.Duration, control dialControlFunc) (net.Conn, error) {
	host, port, err := parseTarget(target)
	if err != nil {
		return nil, err
	}

	dialer := &net.Dialer{Timeout: timeout, Control: control}
	conn, err := dialer.DialContext(ctx, "tcp", p.address())
	if err != nil {
		return nil, err
	}
	fail := func(err error) (net.Conn, error) {
		conn.Close()
		return nil, err
	}
	// A failed deadline silently removes hang protection: fail fast instead.
	if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
		return fail(err)
	}

	// Greeting: VER=0x05, methods (0x00 no-auth, plus 0x02 if credentials).
	var greeting []byte
	if p.hasAuth {
		greeting = []byte{0x05, 0x02, 0x00, 0x02}
	} else {
		greeting = []byte{0x05, 0x01, 0x00}
	}
	if _, err := conn.Write(greeting); err != nil {
		return fail(err)
	}
	methodReply := make([]byte, 2)
	if err := readFullCtx(ctx, conn, methodReply); err != nil {
		return fail(err)
	}
	if methodReply[0] != 0x05 {
		return fail(fmt.Errorf("socks5 bad version 0x%02x", methodReply[0]))
	}
	switch methodReply[1] {
	case 0x00:
		// No auth required.
	case 0x02:
		if !p.hasAuth {
			return fail(fmt.Errorf("socks5 proxy requires auth"))
		}
		user := []byte(p.username)
		pass := []byte(p.password)
		if len(user) > 255 || len(pass) > 255 {
			return fail(fmt.Errorf("socks5 credentials too long"))
		}
		authReq := []byte{0x01, byte(len(user))}
		authReq = append(authReq, user...)
		authReq = append(authReq, byte(len(pass)))
		authReq = append(authReq, pass...)
		if _, err := conn.Write(authReq); err != nil {
			return fail(err)
		}
		authReply := make([]byte, 2)
		if err := readFullCtx(ctx, conn, authReply); err != nil {
			return fail(err)
		}
		if authReply[1] != 0x00 {
			return fail(fmt.Errorf("socks5 auth rejected (0x%02x)", authReply[1]))
		}
	default:
		return fail(fmt.Errorf("socks5 no acceptable auth (0x%02x)", methodReply[1]))
	}

	// CONNECT request: VER CMD RSV ATYP ADDR PORT.
	req := []byte{0x05, 0x01, 0x00}
	if ip4 := net.ParseIP(host).To4(); ip4 != nil {
		req = append(req, 0x01)
		req = append(req, ip4...)
	} else if ip16 := net.ParseIP(host); ip16 != nil {
		req = append(req, 0x04)
		req = append(req, ip16.To16()...)
	} else {
		if len(host) == 0 || len(host) > 255 {
			return fail(fmt.Errorf("socks5 invalid domain %q", host))
		}
		req = append(req, 0x03, byte(len(host)))
		req = append(req, host...)
	}
	req = append(req, byte(port>>8), byte(port))
	if _, err := conn.Write(req); err != nil {
		return fail(err)
	}

	// CONNECT reply: VER REP RSV ATYP BND.ADDR BND.PORT.
	hdr := make([]byte, 4)
	if err := readFullCtx(ctx, conn, hdr); err != nil {
		return fail(err)
	}
	if hdr[0] != 0x05 {
		return fail(fmt.Errorf("socks5 bad reply version 0x%02x", hdr[0]))
	}
	if hdr[1] != 0x00 {
		return fail(fmt.Errorf("%w (code 0x%02x)", errProxyRejected, hdr[1]))
	}
	var addrLen int
	switch hdr[3] {
	case 0x01:
		addrLen = 4
	case 0x04:
		addrLen = 16
	case 0x03:
		ln := make([]byte, 1)
		if err := readFullCtx(ctx, conn, ln); err != nil {
			return fail(err)
		}
		addrLen = int(ln[0])
	default:
		return fail(fmt.Errorf("socks5 bad atyp 0x%02x", hdr[3]))
	}
	rest := make([]byte, addrLen+2)
	if err := readFullCtx(ctx, conn, rest); err != nil {
		return fail(err)
	}
	_ = conn.SetDeadline(time.Time{})
	return conn, nil
}

// dialSOCKS4 opens target through the SOCKS4 proxy. Hostnames resolve
// remotely (SOCKS4a framing: 0.0.0.x marker plus domain suffix).
func (p parsedProxy) dialSOCKS4(ctx context.Context, target string, timeout time.Duration) (net.Conn, error) {
	return p.dialSOCKS4WithControl(ctx, target, timeout, nil)
}

func (p parsedProxy) dialSOCKS4WithControl(ctx context.Context, target string, timeout time.Duration, control dialControlFunc) (net.Conn, error) {
	host, port, err := parseTarget(target)
	if err != nil {
		return nil, err
	}
	if strings.IndexByte(p.username, 0x00) != -1 {
		return nil, fmt.Errorf("socks4 username contains NUL byte")
	}

	dialer := &net.Dialer{Timeout: timeout, Control: control}
	conn, err := dialer.DialContext(ctx, "tcp", p.address())
	if err != nil {
		return nil, err
	}
	// A failed deadline silently removes hang protection: fail fast instead.
	if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
		conn.Close()
		return nil, err
	}

	req := []byte{0x04, 0x01, byte(port >> 8), byte(port)}
	domain := ""
	if ip4 := net.ParseIP(host).To4(); ip4 != nil {
		req = append(req, ip4...)
	} else {
		req = append(req, 0, 0, 0, 1)
		domain = host
	}
	req = append(req, p.username...)
	req = append(req, 0x00)
	if domain != "" {
		req = append(req, domain...)
		req = append(req, 0x00)
	}
	if _, err := conn.Write(req); err != nil {
		conn.Close()
		return nil, err
	}

	reply := make([]byte, 8)
	if err := readFullCtx(ctx, conn, reply); err != nil {
		conn.Close()
		return nil, err
	}
	if reply[0] != 0x00 || reply[1] != 0x5A {
		conn.Close()
		return nil, fmt.Errorf("%w (code 0x%02x)", errProxyRejected, reply[1])
	}
	_ = conn.SetDeadline(time.Time{})
	return conn, nil
}

// readFull reads exactly len(buf) bytes.
func readFull(conn net.Conn, buf []byte) error {
	total := 0
	for total < len(buf) {
		n, err := conn.Read(buf[total:])
		total += n
		if err != nil {
			return err
		}
	}
	return nil
}

// readFullCtx reads exactly len(buf) bytes. The caller holds an absolute
// conn deadline over the whole handshake, which is the actual bound; the
// ctx checks are only early exits so an already-cancelled context (e.g.
// http.Client.Timeout) never parks a worker. No goroutine per read.
func readFullCtx(ctx context.Context, conn net.Conn, buf []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := readFull(conn, buf); err != nil {
		return err
	}
	return ctx.Err()
}
