package main

import "time"

// leaseClock is the time source for lease deadlines and the registry's expiry timer. Production uses
// systemClock. Tests inject a clock whose timers run only when the test advances it, so expiry and
// renewal can be ordered exactly.
type leaseClock interface {
	Now() time.Time
	// AfterFunc arranges for f to run once after d. In production f runs on its own goroutine.
	AfterFunc(d time.Duration, f func()) leaseTimer
}

// leaseTimer is a pending AfterFunc call.
type leaseTimer interface {
	// Stop prevents the call from starting. It reports whether the call was stopped by this call.
	Stop() bool
}

// systemClock is the wall clock. Deadlines carry Go's monotonic reading, so comparisons are not
// affected by wall-clock adjustments.
type systemClock struct{}

func (systemClock) Now() time.Time { return time.Now() }

func (systemClock) AfterFunc(d time.Duration, f func()) leaseTimer { return time.AfterFunc(d, f) }
