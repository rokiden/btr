package main

import (
	"math"
	"os"
	"testing"
	"time"

	"github.com/anacrolix/torrent"
	"golang.org/x/time/rate"
)

// validRateSamples are positive rates in bytes per second: the smallest, a typical value, and the largest
// int64.
var validRateSamples = []int64{1, 1 << 20, 25 << 20, math.MaxInt64}

func TestValidateAcceptsPositiveRateLimits(t *testing.T) {
	for _, bps := range validRateSamples {
		cfg := validConfig()
		cfg.GlobalDownloadBytesPerSec = bps
		cfg.GlobalUploadBytesPerSec = bps
		if err := cfg.Validate(); err != nil {
			t.Errorf("Validate with %d bytes/sec = %v, want nil", bps, err)
		}
	}
}

func TestWireGlobalRateLimitsSharesOneLimiterPerDirection(t *testing.T) {
	const downBPS, upBPS = 3 << 20, 2 << 20
	cfg := newIsolatedClientConfig(t.TempDir(), testMasters(t), false, false)
	down, up, err := wireGlobalRateLimits(cfg, downBPS, upBPS)
	if err != nil {
		t.Fatalf("wireGlobalRateLimits: %v", err)
	}
	if cfg.DownloadRateLimiter != down || cfg.UploadRateLimiter != up {
		t.Fatal("client config does not hold the returned limiters")
	}
	if down.Limit() != rate.Limit(downBPS) || up.Limit() != rate.Limit(upBPS) {
		t.Fatalf("limits = %v down, %v up; want %d and %d bytes/sec", down.Limit(), up.Limit(), downBPS, upBPS)
	}
	// The upload burst is the largest peer request the fork accepts. The download burst is one second of
	// rate, which is above the 1 MiB floor here.
	if got, want := up.Burst(), cfg.MaxAllocPeerRequestDataPerConn; got != want {
		t.Fatalf("upload burst = %d, want the largest peer request %d", got, want)
	}
	if got := down.Burst(); got != downBPS {
		t.Fatalf("download burst = %d, want one second of rate %d", got, downBPS)
	}

	// Bursts below the floor take the floor.
	cfg = newIsolatedClientConfig(t.TempDir(), testMasters(t), false, false)
	down, _, err = wireGlobalRateLimits(cfg, 1000, 1000)
	if err != nil {
		t.Fatalf("wireGlobalRateLimits small rate: %v", err)
	}
	if got := down.Burst(); got != minDownloadBurst {
		t.Fatalf("download burst at 1000 bytes/sec = %d, want floor %d", got, minDownloadBurst)
	}

	// The fork keeps the limiters it is given: NewClient must not replace them or change their bursts.
	cfg = newIsolatedClientConfig(t.TempDir(), testMasters(t), false, false)
	down, up, err = wireGlobalRateLimits(cfg, downBPS, upBPS)
	if err != nil {
		t.Fatal(err)
	}
	cl, err := torrent.NewClient(cfg)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer cl.Close()
	if cfg.DownloadRateLimiter != down || cfg.UploadRateLimiter != up {
		t.Fatal("NewClient replaced the global limiters")
	}
	if down.Burst() != downBPS || up.Burst() != cfg.MaxAllocPeerRequestDataPerConn {
		t.Fatalf("NewClient changed bursts: down %d, up %d", down.Burst(), up.Burst())
	}
}

func TestWireGlobalRateLimitsRejectsInvalidInputWithoutChangingConfig(t *testing.T) {
	tests := []struct {
		name     string
		down, up int64
		maxChunk int
	}{
		{"zero download", 0, 1, 1 << 20},
		{"negative download", -1, 1, 1 << 20},
		{"zero upload", 1, 0, 1 << 20},
		{"negative upload", 1, -1, 1 << 20},
		{"zero peer chunk", 1, 1, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := newIsolatedClientConfig(t.TempDir(), testMasters(t), false, false)
			cfg.MaxAllocPeerRequestDataPerConn = tt.maxChunk
			// The library's default upload limiter is not nil, so compare against the values before the call.
			beforeDown, beforeUp := cfg.DownloadRateLimiter, cfg.UploadRateLimiter
			if _, _, err := wireGlobalRateLimits(cfg, tt.down, tt.up); err == nil {
				t.Fatal("wireGlobalRateLimits succeeded, want an error")
			}
			if cfg.DownloadRateLimiter != beforeDown || cfg.UploadRateLimiter != beforeUp {
				t.Fatal("an invalid request changed the client's limiters")
			}
		})
	}
}

// TestGlobalRateLimitsAcceptEveryValidRate checks that the limiters built for each valid rate can reserve a
// whole burst, which is the largest single reservation the fork makes, and that later delays stay finite.
// Without this check, a burst that was too small or a rate that overflowed would panic on the first chunk.
func TestGlobalRateLimitsAcceptEveryValidRate(t *testing.T) {
	for _, bps := range validRateSamples {
		cfg := newIsolatedClientConfig(t.TempDir(), testMasters(t), false, false)
		down, up, err := wireGlobalRateLimits(cfg, bps, bps)
		if err != nil {
			t.Fatalf("rate %d: %v", bps, err)
		}
		now := time.Now()
		for _, l := range []struct {
			name string
			lim  *rate.Limiter
		}{{"download", down}, {"upload", up}} {
			first := l.lim.ReserveN(now, l.lim.Burst())
			if !first.OK() {
				t.Fatalf("rate %d: %s could not reserve one burst (%d bytes)", bps, l.name, l.lim.Burst())
			}
			// The second reservation of a whole burst must wait, but its delay is finite and non-negative.
			second := l.lim.ReserveN(now, l.lim.Burst())
			if !second.OK() {
				t.Fatalf("rate %d: %s refused a second burst", bps, l.name)
			}
			if d := second.DelayFrom(now); d < 0 || d == rate.InfDuration {
				t.Fatalf("rate %d: %s delay for a second burst = %v, want finite and non-negative", bps, l.name, d)
			}
		}
		if up.Burst() < cfg.MaxAllocPeerRequestDataPerConn {
			t.Fatalf("rate %d: upload burst %d is below the largest peer request %d", bps, up.Burst(), cfg.MaxAllocPeerRequestDataPerConn)
		}
	}
}

func TestStartAppWiresGlobalRateLimits(t *testing.T) {
	const downBPS, upBPS = 3 << 20, 2 << 20
	cfg := testConfig(t)
	cfg.GlobalDownloadBytesPerSec = downBPS
	cfg.GlobalUploadBytesPerSec = upBPS
	a, err := startApp(cfg, t.TempDir())
	if err != nil {
		t.Fatalf("startApp: %v", err)
	}
	defer func() {
		if errs := a.Close(); len(errs) != 0 {
			t.Errorf("Close: %v", errs)
		}
	}()
	if a.downloadLimiter == nil || a.downloadLimiter.Limit() != rate.Limit(downBPS) || a.downloadLimiter.Burst() != downBPS {
		t.Fatalf("download limiter = %+v, want %d bytes/sec", a.downloadLimiter, downBPS)
	}
	defaults := torrent.NewDefaultClientConfig()
	if a.uploadLimiter == nil || a.uploadLimiter.Limit() != rate.Limit(upBPS) || a.uploadLimiter.Burst() != defaults.MaxAllocPeerRequestDataPerConn {
		t.Fatalf("upload limiter = %+v, want %d bytes/sec with the largest peer request as burst", a.uploadLimiter, upBPS)
	}
}

func TestStartAppRejectsInvalidRateLimitWithoutLeakingResources(t *testing.T) {
	root := t.TempDir()
	cfg := testConfig(t)
	cfg.GlobalDownloadBytesPerSec = 0
	if _, err := startApp(cfg, root); err == nil {
		t.Fatal("startApp accepted a zero download rate")
	}
	// Validation runs before any resource is acquired, so the storage root must stay empty.
	if entries, err := os.ReadDir(root); err != nil || len(entries) != 0 {
		t.Fatalf("storage dirs under root = %d (err %v), want none", len(entries), err)
	}
}
