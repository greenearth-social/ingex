package common

import (
	"errors"
	"testing"
	"time"
)

var errDown = errors.New("down")

func openBreaker(t *testing.T, cooldown time.Duration) *CircuitBreaker {
	t.Helper()
	b := NewCircuitBreaker("svc", 3, cooldown, NewLogger(false))
	for range 3 {
		if !b.Allow() {
			t.Fatal("a closed breaker refused a call")
		}
		b.Failure(errDown)
	}
	return b
}

func TestCircuitBreakerOpensAfterConsecutiveFailures(t *testing.T) {
	b := openBreaker(t, time.Hour)
	if b.Allow() || !b.IsOpen() {
		t.Error("breaker still allows calls after reaching its threshold")
	}
}

func TestCircuitBreakerSuccessResetsTheCount(t *testing.T) {
	b := NewCircuitBreaker("svc", 3, time.Hour, NewLogger(false))
	for range 5 {
		b.Failure(errDown)
		b.Failure(errDown)
		b.Success()
	}
	if b.IsOpen() {
		t.Error("breaker opened on failures that were never consecutive")
	}
}

func TestCircuitBreakerAdmitsOneProbeAfterCooldown(t *testing.T) {
	b := openBreaker(t, 10*time.Millisecond)
	time.Sleep(20 * time.Millisecond)
	if b.IsOpen() {
		t.Error("IsOpen must allow for the probe once the cooldown has passed")
	}
	if !b.Allow() {
		t.Fatal("no probe admitted after the cooldown")
	}
	if b.Allow() {
		t.Error("a second call was admitted while the probe was in flight")
	}
	b.Success()
	if !b.Allow() || b.IsOpen() {
		t.Error("a successful probe must close the breaker")
	}
}

func TestCircuitBreakerFailedProbeRestartsCooldown(t *testing.T) {
	b := openBreaker(t, 50*time.Millisecond)
	time.Sleep(60 * time.Millisecond)
	if !b.Allow() {
		t.Fatal("no probe admitted after the cooldown")
	}
	b.Failure(errDown)
	if b.Allow() {
		t.Error("a failed probe must start another cooldown")
	}
	time.Sleep(60 * time.Millisecond)
	if !b.Allow() {
		t.Error("no further probe after the second cooldown")
	}
}

// Calls in flight when the breaker opens report their failures afterwards.
// They must not postpone the probe.
func TestCircuitBreakerIgnoresLateFailures(t *testing.T) {
	b := openBreaker(t, 40*time.Millisecond)
	time.Sleep(25 * time.Millisecond)
	b.Failure(errDown)
	time.Sleep(25 * time.Millisecond)
	if !b.Allow() {
		t.Error("a late failure pushed the probe back")
	}
}

func TestCircuitBreakerAbandonReleasesTheProbe(t *testing.T) {
	b := openBreaker(t, time.Millisecond)
	time.Sleep(5 * time.Millisecond)
	if !b.Allow() {
		t.Fatal("no probe admitted after the cooldown")
	}
	b.Abandon()
	if !b.Allow() {
		t.Error("an abandoned probe left the breaker stuck open")
	}
}
