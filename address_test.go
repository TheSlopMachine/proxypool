package proxypool

import (
	"bufio"
	"context"
	"net"
	"strings"
	"testing"
	"time"
)

func TestIsPublicCandidateHost(t *testing.T) {
	cases := map[string]bool{
		"203.0.113.7":      true,
		"8.8.8.8":          true,
		"2606:4700::1111":  true,
		"proxy.example":    true,
		"127.0.0.1":        false,
		"10.1.2.3":         false,
		"172.16.0.1":       false,
		"192.168.1.1":      false,
		"169.254.169.254":  false,
		"100.64.0.1":       false,
		"0.0.0.0":          false,
		"198.18.0.1":       false,
		"224.0.0.1":        false,
		"240.0.0.1":        false,
		"::1":              false,
		"fe80::1":          false,
		"fc00::1":          false,
		"::ffff:127.0.0.1": false,
		"64:ff9b::7f00:1":  false,
		"2002:7f00:1::":    false,
		"localhost":        false,
		"router.local":     false,
		"db.internal":      false,
		"":                 false,
	}
	for host, want := range cases {
		if got := isPublicCandidateHost(host); got != want {
			t.Errorf("isPublicCandidateHost(%q) = %v, want %v", host, got, want)
		}
	}
}

func TestIngestRejectsNonPublicCandidatesAndPurgesCache(t *testing.T) {
	p, _ := NewPool(NewMemoryCache())
	p.cache.Set(ProxyState{URL: "http://192.168.0.5:3128", IP: "192.168.0.5", Port: 3128})
	p.RegisterProxySource(stubPoolSource{urls: []string{"http://127.0.0.1:38082", "http://10.0.0.1:8080", "http://203.0.113.9:8080"}, name: "feed"})
	p.ingestOnce(time.Now().UTC())
	if _, ok := p.cache.Get("http://192.168.0.5:3128"); ok {
		t.Fatal("cached private proxy must be purged on ingest")
	}
	p.sched.mu.Lock()
	defer p.sched.mu.Unlock()
	if len(p.sched.candQ) != 1 || p.sched.candQ[0].URL != "http://203.0.113.9:8080" {
		t.Fatalf("only the public candidate must queue, got %+v", p.sched.candQ)
	}
}

func TestVerifyHandshakeHTTPSendsProxyAuthorization(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				reader := bufio.NewReader(c)
				authorized := false
				for {
					line, err := reader.ReadString('\n')
					if err != nil {
						return
					}
					if line == "\r\n" {
						break
					}
					// "user:pass" in base64.
					if strings.HasPrefix(line, "Proxy-Authorization: Basic dXNlcjpwYXNz") {
						authorized = true
					}
				}
				if authorized {
					_, _ = c.Write([]byte("HTTP/1.1 200 Connection established\r\n\r\n"))
					return
				}
				_, _ = c.Write([]byte("HTTP/1.1 407 Proxy Authentication Required\r\n\r\n"))
			}(conn)
		}
	}()
	address := listener.Addr().String()
	if err := verifyHandshake(context.Background(), "http://user:pass@"+address, testTimeout); err != nil {
		t.Fatalf("authenticated HTTP proxy must pass: %v", err)
	}
	if err := verifyHandshake(context.Background(), "http://"+address, testTimeout); err == nil {
		t.Fatal("HTTP proxy demanding auth must fail without credentials")
	}
}

func TestRunCheckHeldRecoversReporterPanic(t *testing.T) {
	p, _ := NewPool(NewMemoryCache())
	reporter := &panickingReporter{}
	p.RegisterReporter(reporter)
	p.reportPanic("check", "boom")
	if reporter.events != 1 {
		t.Fatalf("panic must be reported once, got %d", reporter.events)
	}
}

type panickingReporter struct{ events int }

func (r *panickingReporter) ReportProxy(ProxyReport) { panic("reporter failure") }
func (r *panickingReporter) ReportStats(PoolStats)   {}
func (r *panickingReporter) ReportEvent(event PoolEvent) {
	if event.Kind == "panic" {
		r.events++
	}
}
