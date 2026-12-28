package main

import (
	"io"
	"os"
	"strings"
	"testing"

	proxypool "github.com/TheSlopMachine/proxypool/v2"
)

type stubSource struct{ status int }

func (s stubSource) Name() string    { return "stub" }
func (s stubSource) LastStatus() int { return s.status }

// TestCSVRowMatchesHeader guards the positional csvHeader/Report contract:
// the formatted row must carry exactly the header's pipes plus one extra
// pipe per additional source (joinStatuses embeds N-1 pipes in the last
// column). Column drift between header and row is otherwise silent.
func TestCSVRowMatchesHeader(t *testing.T) {
	headerPipes := strings.Count(csvHeader, "|")

	old := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}
	os.Stdout = w
	// Production wires exactly 3 sources (proxifly/speedx/monosans) matching
	// the 3 trailing header columns; joinStatuses embeds N-1 pipes, so the
	// row matches the header only when N == 3.
	reporter := NewLabReporter(nil, stubSource{200}, stubSource{304}, stubSource{500})
	reporter.ReportStats(proxypool.PoolStats{})
	_ = w.Close()
	os.Stdout = old
	out, _ := io.ReadAll(r)
	row := strings.TrimSpace(string(out))

	if got := strings.Count(row, "|"); got != headerPipes {
		t.Fatalf("row has %d pipes, want header's %d (3 sources): %q", got, headerPipes, row)
	}
}

func TestNameMapDropsURLsThatLeftLiveSet(t *testing.T) {
	reporter := NewLabReporter(nil)
	reporter.ReportProxy(proxypool.ProxyReport{URL: "http://203.0.113.1:8080"})
	reporter.ReportProxy(proxypool.ProxyReport{URL: "http://203.0.113.2:8080"})
	first := reporter.nameMap["http://203.0.113.1:8080"]
	second := reporter.nameMap["http://203.0.113.2:8080"]
	if first == "" || second == "" || first == second {
		t.Fatalf("expected distinct names, got %q and %q", first, second)
	}

	reporter.RetainLive([]string{"http://203.0.113.2:8080"})
	if _, ok := reporter.nameMap["http://203.0.113.1:8080"]; ok {
		t.Fatal("name for a URL that left the live set must be dropped")
	}
	if got := reporter.nameMap["http://203.0.113.2:8080"]; got != second {
		t.Fatalf("name for a URL still present changed: got %q, want %q", got, second)
	}

	reporter.ReportProxy(proxypool.ProxyReport{URL: "http://203.0.113.2:8080"})
	if got := reporter.nameMap["http://203.0.113.2:8080"]; got != second {
		t.Fatalf("stable name was reassigned: got %q, want %q", got, second)
	}
}
