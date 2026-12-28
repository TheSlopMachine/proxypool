# proxypool

A high-performance, modular Go proxy pool library designed for public and private proxy management. Built to handle the harsh realities of public proxy scraping: extreme mortality rates, ephemeral flapping, and zombie server accumulation.

---

## Features

* **Two-Phase Fast Verification:** Per-protocol tunnel handshakes (raw `CONNECT` for HTTP/S, in-house deadline-bounded SOCKS4/4a and SOCKS5 with optional `user:pass` auth) to weed out dead nodes, followed by dual-endpoint probing through each proxy's own transport.
* **Auto-Discovery of Geolocation:** Discovers proxy exit countries on-the-fly using Cloudflare's trace diagnostic endpoint without external GeoIP databases.
* **Continuous Time-Normalized Scoring ($\Delta t$):** Immunity against rapid refresh spam and long pauses; reputation scales strictly with elapsed observation time.
* **Grace Buffering for Veteran Proxies:** A reputation credit system shields reliable servers from being exiled over transient network drops or short outages.
* **Truncated Exponential Backoff with Jitter:** De-synchronizes dead "zombie" revival spikes and pushes offline servers into sleep intervals of up to `SoftBanMax` (default 6 hours).
* **Pluggable Architecture:** Fully decoupled `ProxySource`, `CacheSource`, and structured `Reporter` contracts with four scheduler lanes.

---

## Installation

```bash
go get github.com/TheSlopMachine/proxypool/v2
```

### Port-Less Proxy Router

`NewRouter` wraps any `Backend` (`pool.AsBackend()` or a custom implementation) to provide port-less TCP tunneling (`DialContext`), self-healing HTTP transport (`Transport`), and protocol-agnostic connection serving (`ServeConn`):

```go
router := proxypool.NewRouter(pool.AsBackend())
defer router.Close()

client := &http.Client{
	Transport: router.Transport(func(req *http.Request) (proxypool.RoutePolicy, error) {
		return proxypool.RoutePolicy{Countries: []string{"US", "DE"}}, nil
	}, nil),
}
```

---

## Quickstart

```go
package main

import (
	"fmt"
	"time"

	"github.com/TheSlopMachine/proxypool/v2"
)

func main() {
	// 1. Initialize pool with a storage backend (nil cache is an error)
	pool, err := proxypool.NewPool(proxypool.NewMemoryCache())
	if err != nil {
		panic(err)
	}

	// 2. Register one or more proxy sources
	pool.RegisterProxySource(NewMyProxySource())

	// 3. Trigger verification cycle
	pool.Refresh()

	// 4. Query working proxies with optional criteria
	targetCountry := "DE"
	maxLatency := 600 * time.Millisecond
	minScore := 5.0
	limit := 10

	proxies := pool.ListProxies(proxypool.ProxyFilter{
		Location:   &targetCountry,
		MaxLatency: &maxLatency,
		MinScore:   &minScore,
		Limit:      &limit,
	})

	for _, p := range proxies {
		fmt.Printf("Proxy: %s | Country: %s | Latency: %v | Score: %.2f\n",
			p.URL, p.Location, p.Latency, p.Score)
	}
}
```

---

## Architecture & Extensibility

The library delegates storage, feed acquisition, and telemetry to clean interfaces, while retaining internal control over proxy validation and scoring.

### 1. `ProxySource` Contract

A `ProxySource` provides raw proxy URLs to the pool. It is source-agnostic—whether it scrapes an HTML table, reads a local file, or polls an API with conditional headers:

```go
type ProxySource interface {
	Name() string
	FetchList() []string // Return empty slice if no changes occurred
}
```

#### Traffic Optimization (`200 OK` vs. `304 Not Modified`)
Because the pool is completely agnostic to upstream transport protocols, **conditional HTTP caching is the source's responsibility**. If your upstream provider supports `ETag` or `If-Modified-Since`, track these headers inside your `ProxySource`:

```go
type MyAPISource struct {
	url     string
	etag    string
	lastMod string
}

func (s *MyAPISource) FetchList() []string {
	req, _ := http.NewRequest("GET", s.url, nil)
	if s.etag != "" {
		req.Header.Set("If-None-Match", s.etag)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode == http.StatusNotModified {
		return nil // 304: zero JSON downloaded or parsed
	}
	defer resp.Body.Close()

	s.etag = resp.Header.Get("ETag")
	// parse and return []string...
}
```

When an empty slice is returned, the pool bypasses ingestion and evaluates only local proxies due for health checks or revivals.

Incoming raw URLs are automatically canonicalized by the pool (lowercase `http`/`https`/`socks4`/`socks5` schemes, preserved `user[:pass]@` credentials, default ports 80/443/1080, and standard `host:port` extraction), ensuring deduplication across multiple sources.

---

### 2. `CacheSource` Contract

`CacheSource` is a passive key-value state store. It must **not** alter, mutate, or validate incoming data.

```go
type CacheSource interface {
	Get(url string) (ProxyState, bool)
	Set(state ProxyState)
	All() []ProxyState
	Delete(url string)
	Clear()
}
```

* **Storage:** `NewPool(cache)` takes the storage backend as a constructor argument and returns an error on a nil cache. `NewMemoryCache()` supplies the default concurrent-safe in-memory backend.
* **Ownership:** The pool owns the cache after `NewPool`. Later `Delete` or `Clear` on the original handle skips the alive index and is unsupported. Use `ProxyPool.Delete` and `ProxyPool.Clear`.
* **Memory cache capacity:** `Delete` on the memory cache leaves map buckets. `Clear` replaces the map and is what returns that capacity. `Reset` drops derived pool state and does not touch the cache.
* **Custom backends:** Pass any `CacheSource` (e.g., Redis, SQLite, PostgreSQL) directly to `NewPool`; the pool wraps it without runtime migration between backends.

---

### 3. `Reporter` Contract

The pool exposes structured telemetry hooks for completed checks, periodic pool statistics, and state transitions:

```go
type Reporter interface {
	ReportProxy(report ProxyReport)
	ReportStats(stats PoolStats)
	ReportEvent(event PoolEvent)
}
```

`ReportProxy` receives one event per completed proxy check. `ReportStats` receives aggregate state snapshots on `Config.StatsInterval`. `ReportEvent` receives mode, network, limiter, ingest, and breaker transitions.

### 4. `Scheduler` and Modes

`Start(ctx)` launches four independent lanes: `foreground` and `background` consume the candidate queue, `liveness` handles due alive or suspect proxies, and `revival` handles forced checks and due banned proxies. A single adaptive limiter caps total concurrency across all lanes.

The pool starts in `foreground`. It switches to `background` when the alive count reaches `HighWater`, and returns to `foreground` below `LowWater`. When foreground is starved of candidates, revival can use the majority of the concurrency budget to recover banned proxies.

`RecheckBanned(BanFilter)` queues explicit revival checks without extending or shortening `ReviveAt` on failed forced checks.

### 5. `TimeoutConfig` Contract

Network budgets live in one struct — the single source of truth (defaults: 3s handshake, 5s probe). Concurrency is controlled by the adaptive limiter:

```go
pool.SetTimeout(proxypool.TimeoutConfig{Handshake: 3 * time.Second, Probe: 5 * time.Second})
pool.SetLimits(10, 50, 500)
```

Supported schemes are centralized too: feeds filter with `proxypool.IsSupportedScheme` (`socks4a` canonicalizes to `socks4`).

---

## Demands: `Require`

`Require(ctx, RequireOptions)` hands out alive proxies for callers that need a specific exit country.

- `Countries` is an OR list of ISO codes; empty accepts any country. Invalid codes return `ErrInvalidCountry`.
- `Exclude` lists proxy URLs that are never returned to this caller. `Limit` caps the number of distinct proxies returned.
- A matching alive proxy is returned immediately. Otherwise the call registers a demand and waits until a match becomes alive, `Timeout` (default `Config.RequireTimeout`, 60s) elapses, or `ctx` is done.
- Timeout returns `TimedOut=true` with a nil error. The caller decides the fallback; the pool never falls back to a direct connection.
- Waiters with the same country set share one demand. Cancelling `ctx` releases only the waiter; the demand stays registered for `Config.DemandTTL` (default 5m). `Config.MaxDemands` caps distinct demands (`ErrDemandLimit`).
- Registered demands appear in `PoolStats.Demands`; `demand_created`, `demand_satisfied`, `demand_expired` and `require_timeout` are reported as `PoolEvent`s.

### Demand scheduling

Registered demands steer the scheduler without changing the pool modes:

- A demand is **hot** while it has waiters, or while nothing matches inside `Config.DemandTTL`. A hot demand switches lane gating to the foreground profile (candidates 65%, liveness 15%, revival 20% of the limit).
- A demand is **replenishing** while fewer than `Want` (default `Config.CountryTarget`) alive proxies match, until `Config.ReplenishTTL` after its last use. In background mode this multiplies candidate intensity by 4; at the target it returns to 1x.
- Banned proxies whose last known `Location` matches are force-rechecked first (soft failures first, at most 20 per 2s, once per 2 minutes each). Failed forced rechecks leave `Penalty` and `ReviveAt` unchanged.
- Candidates whose source hint (`TaggedURL.Country`) matches a demanded country are checked before the rest. The hint only orders the queue; the probe sets the real `Location`.
- `demand_priority` events report `idle`, `hot` and `replenish` transitions; `PoolStats.Demands` carries per-demand `State`, `Alive` and `Target`.

## The Mathematics & Design

Public proxy lists exhibit extreme behavior: **~98% of scraped proxies are dead servers**, newly discovered proxies have a **75%+ first-minute mortality rate**, and fewer than **1% remain viable over 8+ hours**. 

The engine uses several targeted techniques to stabilize this environment:

### 1. Two-Phase Dual-Endpoint Probing

Supported proxy schemes: `http`, `https`, `socks4` (`socks4a` canonicalizes to `socks4` with remote hostname resolution), `socks5`. Credentials embedded as `user[:pass]@` apply to every scheme. Omitted ports default to 80 / 443 / 1080 (SOCKS).

1. **Phase 1: Tunnel Handshake (Fast Filter)**
   Attempts a tunnel to `1.1.1.1:443` through the proxy with a strict 4-second timeout: a raw TCP `CONNECT` handshake for HTTP/S (first status line read from a stack-allocated buffer without heap allocations or TLS overhead), a SOCKS4 `CONNECT` request expecting grant `0x5A`, or a SOCKS5 `CONNECT` (RFC 1928, RFC 1929 auth when userinfo is present). Fails dead nodes in milliseconds.
2. **Phase 2: Dual-Endpoint Probe**  
   * **If `Location == ""` (New Node):** Probes `https://www.cloudflare.com/cdn-cgi/trace`. Measures real HTTPS round-trip time and parses `loc=XX` to discover the exit country.
   * **If `Location != ""` (Known Node):** Probes `http://cp.cloudflare.com/generate_204`. A zero-body HTTP 204 check that updates latency and uptime scores with minimal bandwidth.

---

### 2. Continuous Time-Normalized Scaling ($\Delta t$)

To prevent rapid polling loops (e.g., a 5-second tick) from inflating scores or penalizing momentary drops too heavily, state transitions scale with elapsed time:

$$\Delta t = \frac{\text{now} - \text{lastCheckedAt}}{1\text{ minute}}$$

$$\delta = \begin{cases} 
1.0 & \text{if first check (lastCheckedAt is zero)} \\
\min(1.0, \; \max(0.01, \; \Delta t)) & \text{otherwise}
\end{cases}$$

* **Anti-Spam ($\Delta t < 1.0$):** Twelve consecutive 5-second checks only accumulate $\mathbf{1.0}$ point total.
* **Stale Absence Cap ($\Delta t > 1.0$):** Capping $\delta$ at $1.0$ guarantees that after an offline weekend, a single check cannot award or deduct thousands of points.

---

### 3. The Score vs. Penalty Ratio Model

A penalty-only backoff punishes good proxies unfairly during momentary router restarts or transient Cloudflare rate limits. 

We decouple health into two interacting variables:
* **`Score` $[0.0, 10.0]$:** Earned incrementally on successful checks.
* **`Penalty` $[0.0, \infty)$:** Incremented on failures.

$$\text{baseMinutes} = \max\left(1.0, \; \min\left(2880.0, \; 15.0 \cdot \frac{2^{\text{Penalty}}}{2.5^{\text{Score}}}\right)\right)$$

Because **$2.5 > 2.0$**, score is weighted more heavily than penalty:
* **The Veteran Shield:** A proxy with `Score = 10.0` that fails will evaluate to a **1-minute ban** ($\text{base} \approx 0.007\text{m}$, clamped to $1.0\text{m}$). It stays in the active retry loop to catch quick recoveries. If the outage continues, its score gradually depletes until the exponential penalty takes over.
* **The Zombie Hammer:** A dead proxy with `Score = 0.0` ramps exponentially on consecutive failures ($30\text{m} \to 60\text{m} \to 120\text{m} \to 240\text{m}$) up to a **48-hour ceiling (2,880m)**.

---

### 4. Randomized Jitter Dispersion

When thousands of dead proxies are imported in an initial batch, a deterministic backoff causes them to revive at the exact same minute ($+30\text{m}$, $+60\text{m}$, $+120\text{m}$), producing massive network spikes.

The engine applies a continuous $\pm 15\%$ uniform random jitter to all bans over 1 minute:

$$\text{jitter} = 0.85 + (0.30 \times \text{rand}())$$

$$\text{banMinutes} = \max(1.0, \; \text{baseMinutes} \times \text{jitter})$$

This smooths out periodic surges into a continuous, low-overhead background stream.

---

### 5. Manual Exclusion (`MarkDead`)

Probes cannot observe every fault: a proxy passing TCP handshakes and liveness checks may still break a specific upstream (e.g., TLS interception that only fails certificate verification). `MarkDead` records such upstream-observed faults on a channel orthogonal to probe scoring: it flips `IsDead`, extends `ReviveAt` on an escalating schedule ($15\text{m} \to 4\text{h}$ cap), and tracks its own counter in metadata. It never touches `Score` or `Penalty`, so neither the Veteran Shield nor probe healing can undo a manual mark, and manual marks never corrupt earned reputation. Repeat marks escalate; a full idle day forgives. Refresh write-back merges newer manual marks over stale pipeline snapshots instead of overwriting them.

---

## Research: Proxy Lab & Visualizer

The repository includes a companion research tool in `cmd/proxy_lab/` used to run empirical benchmarks and tune scoring parameters.

It streams pipe-delimited telemetry rows into a CSV file, assigning persistent sequential 3-letter identifiers (`AAA`, `AAB` ... `ZZZ`) to individual proxies to monitor long-term behavior.

```powershell
go run .\cmd\proxy_lab\main.go -interval 5m -samples 100 -table table.csv
```

You can inspect the generated telemetry using the standalone web dashboard:

👉 **Interactive Dashboard Visualizer:** [theslopmachine.github.io/proxypool/web/proxy_viewer.html](https://theslopmachine.github.io/proxypool/web/proxy_viewer.html)

*(The visualizer runs client-side in your browser; drop your generated CSV into the page to plot latency distributions, pool churn, and stability curves).*

---

## License

This project is licensed under the [MIT License](LICENSE.txt).