package common

import (
	"errors"
	"sync"
	"time"
)

// ErrCircuitOpen is returned in place of making a call while a CircuitBreaker
// is open: the service has been failing, and the call was not attempted.
var ErrCircuitOpen = errors.New("circuit breaker open")

// CircuitBreaker stops calls to a service that has stopped answering.
//
// It opens after threshold consecutive failures, refuses calls for cooldown,
// then lets a single probe through: a probe that succeeds closes it, one that
// fails starts another cooldown.
//
// It exists for advisory services on the ingest hot path. Without it, every
// batch re-discovers an outage by itself, spending its full budget of timeouts
// and retries, and ingestion falls to the rate the timeouts allow.
//
// Callers ask Allow before each attempt and report exactly one of Success,
// Failure or Abandon after it. Safe for concurrent use.
type CircuitBreaker struct {
	name      string
	threshold int
	cooldown  time.Duration
	logger    *IngestLogger

	mu       sync.Mutex
	failures int // consecutive, while closed
	open     bool
	probing  bool // a probe is in flight, while open
	retryAt  time.Time
}

// NewCircuitBreaker creates a closed breaker. name prefixes its log lines and
// its <name>.circuit.open_gauge metric (1 while open).
func NewCircuitBreaker(name string, threshold int, cooldown time.Duration, logger *IngestLogger) *CircuitBreaker {
	if threshold <= 0 {
		threshold = 1
	}
	b := &CircuitBreaker{name: name, threshold: threshold, cooldown: cooldown, logger: logger}
	// Reported from the start, so "closed" and "not running" look different.
	b.logger.Metric(b.metricName(), 0)
	return b
}

func (b *CircuitBreaker) metricName() string { return b.name + ".circuit.open_gauge" }

// Allow reports whether to make a call now. A true result while the breaker is
// open claims the probe, so the caller must report the call's outcome.
func (b *CircuitBreaker) Allow() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.open {
		return true
	}
	if !b.wouldProbe() {
		return false
	}
	b.probing = true
	return true
}

// IsOpen reports whether Allow would refuse a call, without claiming the probe.
// For skipping work that precedes the call, such as waiting for a rate limiter.
func (b *CircuitBreaker) IsOpen() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.open && !b.wouldProbe()
}

func (b *CircuitBreaker) wouldProbe() bool {
	return !b.probing && !time.Now().Before(b.retryAt)
}

// Success records that the service answered, which closes the breaker.
func (b *CircuitBreaker) Success() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.failures = 0
	b.probing = false
	if b.open {
		b.open = false
		b.logger.Metric(b.metricName(), 0)
		b.logger.Info("%s is answering again; resuming calls", b.name)
	}
}

// Failure records that the service did not answer properly.
func (b *CircuitBreaker) Failure(err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.open {
		// Only the probe restarts the cooldown. Calls that were already in
		// flight when the breaker opened would otherwise keep pushing it back.
		if b.probing {
			b.probing = false
			b.retryAt = time.Now().Add(b.cooldown)
		}
		return
	}
	b.failures++
	if b.failures < b.threshold {
		return
	}
	b.failures = 0
	b.open = true
	b.retryAt = time.Now().Add(b.cooldown)
	b.logger.Metric(b.metricName(), 1)
	b.logger.Error("%s failed %d times in a row; pausing calls and retrying every %s (last error: %v)",
		b.name, b.threshold, b.cooldown, err)
}

// Abandon records a call that says nothing about the service, such as one cut
// off by the caller's own deadline. It releases the probe if the call held it.
func (b *CircuitBreaker) Abandon() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.probing = false
}
