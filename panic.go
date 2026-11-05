package proxypool

import (
	"fmt"
	"runtime/debug"
	"time"
)

// reportPanic converts a recovered panic into a "panic" pool event so one
// faulty probe, source or reporter never terminates the host process. A panic
// raised by the reporter itself while reporting is dropped: there is no
// channel left to surface it.
func (p *ProxyPool) reportPanic(operation string, recovered any) {
	defer func() { _ = recover() }()
	p.mu.RLock()
	reporter := p.reporter
	p.mu.RUnlock()
	if reporter == nil {
		return
	}
	reporter.ReportEvent(PoolEvent{
		Time: time.Now().UTC(),
		Kind: "panic",
		Fields: map[string]string{
			"operation": operation,
			"detail":    fmt.Sprint(recovered),
			"stack":     string(debug.Stack()),
		},
	})
}
