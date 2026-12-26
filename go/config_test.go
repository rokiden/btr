package main

import (
	"bytes"
	"errors"
	"flag"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// testDataDir is an absolute data directory used by config-only tests; it is never created.
const testDataDir = "/var/cache/btr-go-peer"

// requiredArgs supplies the explicit listen addresses and data directory that have no default.
var requiredArgs = []string{"-listen", "127.0.0.1:6881", "-api-listen", "127.0.0.1:51414", "-data-dir", testDataDir}

// validConfig returns DefaultConfig with the required listen addresses and data directory set.
func validConfig() Config {
	cfg := DefaultConfig()
	cfg.BitTorrentListenAddr = "127.0.0.1:6881"
	cfg.ControlAPIListenAddr = "127.0.0.1:51414"
	cfg.DataDir = testDataDir
	return cfg
}

func TestDefaultConfigMatchesProfileExceptRequiredAddresses(t *testing.T) {
	cfg := DefaultConfig()

	checks := []struct {
		name string
		got  any
		want any
	}{
		{"BitTorrentListenAddr", cfg.BitTorrentListenAddr, ""},
		{"ControlAPIListenAddr", cfg.ControlAPIListenAddr, ""},
		{"DataDir", cfg.DataDir, ""},
		{"MetricsListenAddr", cfg.MetricsListenAddr, "127.0.0.1:9100"},
		{"MasterAllowlist", cfg.masterAllowlistString(), "127.0.0.1/32,::1/128"},
		{"MaxActiveTorrents", cfg.MaxActiveTorrents, 8},
		{"HandshakeTimeout", cfg.HandshakeTimeout, 5 * time.Second},
		{"MaxBufferBytes", cfg.MaxBufferBytes, int64(256 << 20)},
		{"GlobalDownloadBytesPerSec", cfg.GlobalDownloadBytesPerSec, int64(25 << 20)},
		{"GlobalUploadBytesPerSec", cfg.GlobalUploadBytesPerSec, int64(50 << 20)},
		{"ClientDebug", cfg.ClientDebug, false},
		{"WireDebug", cfg.WireDebug, false},
	}
	for _, c := range checks {
		if c.got != c.want {
			t.Errorf("%s = %v, want %v", c.name, c.got, c.want)
		}
	}
}

func TestDefaultConfigRequiresListenAddressesAndDataDir(t *testing.T) {
	err := DefaultConfig().Validate()
	if err == nil {
		t.Fatal("DefaultConfig() passed validation without required settings")
	}
	for _, want := range []string{"-listen is required", "-api-listen is required", "-data-dir is required"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not contain %q", err, want)
		}
	}
	if err := validConfig().Validate(); err != nil {
		t.Fatalf("validConfig() = %v, want nil", err)
	}
}

func TestParseConfigWithoutArgsReportsMissingRequiredSettings(t *testing.T) {
	_, err := ParseConfig(nil, &bytes.Buffer{})
	if err == nil {
		t.Fatal("ParseConfig(nil) succeeded, want missing-required-setting error")
	}
	for _, want := range []string{"-listen is required", "-api-listen is required", "-data-dir is required"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not contain %q", err, want)
		}
	}
}

func TestParseConfigRequiresEachListenAddressAndDataDir(t *testing.T) {
	tests := []struct {
		name    string
		args    []string
		want    string
		notWant string
	}{
		{"only listen", []string{"-listen", "0.0.0.0:6881", "-data-dir", testDataDir}, "-api-listen is required", "-listen is required"},
		{"only api listen", []string{"-api-listen", "10.20.0.1:51414", "-data-dir", testDataDir}, "-listen is required", "-api-listen is required"},
		{"empty listen", []string{"-listen", "", "-api-listen", "10.20.0.1:51414", "-data-dir", testDataDir}, "-listen is required", "-api-listen is required"},
		{"empty api listen", []string{"-listen", "0.0.0.0:6881", "-api-listen", "", "-data-dir", testDataDir}, "-api-listen is required", "-listen is required"},
		{"missing data dir", []string{"-listen", "0.0.0.0:6881", "-api-listen", "10.20.0.1:51414"}, "-data-dir is required", "-data-dir must be"},
		{"empty data dir", []string{"-listen", "0.0.0.0:6881", "-api-listen", "10.20.0.1:51414", "-data-dir", ""}, "-data-dir is required", "-listen is required"},
		{"whitespace data dir", []string{"-listen", "0.0.0.0:6881", "-api-listen", "10.20.0.1:51414", "-data-dir", "   "}, "-data-dir is required", "-listen is required"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := ParseConfig(tt.args, &bytes.Buffer{})
			if err == nil {
				t.Fatalf("ParseConfig(%q) succeeded, want %q", tt.args, tt.want)
			}
			lines := strings.Split(err.Error(), "\n")
			if !hasLinePrefix(lines, tt.want) {
				t.Fatalf("error = %q, want line %q", err, tt.want)
			}
			if hasLinePrefix(lines, tt.notWant) {
				t.Fatalf("error = %q, must not report %q", err, tt.notWant)
			}
		})
	}
}

// hasLinePrefix reports whether any line starts with prefix. Error lines begin with the flag name.
func hasLinePrefix(lines []string, prefix string) bool {
	for _, line := range lines {
		if strings.HasPrefix(line, prefix) {
			return true
		}
	}
	return false
}

func TestParseConfigWithRequiredArgsReturnsDefaults(t *testing.T) {
	cfg, err := ParseConfig(requiredArgs, &bytes.Buffer{})
	if err != nil {
		t.Fatal(err)
	}
	want := validConfig()
	if cfg.BitTorrentListenAddr != want.BitTorrentListenAddr ||
		cfg.ControlAPIListenAddr != want.ControlAPIListenAddr ||
		cfg.DataDir != want.DataDir ||
		cfg.MetricsListenAddr != want.MetricsListenAddr ||
		cfg.masterAllowlistString() != want.masterAllowlistString() ||
		cfg.MaxActiveTorrents != want.MaxActiveTorrents ||
		cfg.HandshakeTimeout != want.HandshakeTimeout ||
		cfg.MaxBufferBytes != want.MaxBufferBytes ||
		cfg.GlobalDownloadBytesPerSec != want.GlobalDownloadBytesPerSec ||
		cfg.GlobalUploadBytesPerSec != want.GlobalUploadBytesPerSec {
		t.Fatalf("ParseConfig(requiredArgs) = %+v, want defaults %+v", cfg, want)
	}
}

func TestParseConfigOverridesEveryField(t *testing.T) {
	args := []string{
		"-listen", "0.0.0.0:51413",
		"-api-listen", "10.20.0.1:51414",
		"-data-dir", "/srv/btr-cache",
		"-metrics-listen", "[::1]:9200",
		"-allow", "10.20.0.2/32, 10.20.0.3/32",
		"-max-torrents", "4",
		"-handshake-timeout", "2s",
		"-max-buffer-bytes", "1048576",
		"-global-download-bytes-per-sec", "1000",
		"-global-upload-bytes-per-sec", "2000",
		"-debug",
		"-wire-debug",
	}
	cfg, err := ParseConfig(args, &bytes.Buffer{})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.BitTorrentListenAddr != "0.0.0.0:51413" ||
		cfg.ControlAPIListenAddr != "10.20.0.1:51414" ||
		cfg.DataDir != "/srv/btr-cache" ||
		cfg.MetricsListenAddr != "[::1]:9200" ||
		cfg.masterAllowlistString() != "10.20.0.2/32,10.20.0.3/32" ||
		cfg.MaxActiveTorrents != 4 ||
		cfg.HandshakeTimeout != 2*time.Second ||
		cfg.MaxBufferBytes != 1048576 ||
		cfg.GlobalDownloadBytesPerSec != 1000 ||
		cfg.GlobalUploadBytesPerSec != 2000 ||
		!cfg.ClientDebug || !cfg.WireDebug {
		t.Fatalf("overrides not applied: %+v", cfg)
	}
}

func TestParseConfigResolvesRelativeDataDir(t *testing.T) {
	cwd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	args := []string{
		"-listen", "127.0.0.1:6881",
		"-api-listen", "127.0.0.1:51414",
		"-data-dir", filepath.Join("relative", "cache"),
	}
	cfg, err := ParseConfig(args, &bytes.Buffer{})
	if err != nil {
		t.Fatal(err)
	}
	want := filepath.Join(cwd, "relative", "cache")
	if cfg.DataDir != want || !filepath.IsAbs(cfg.DataDir) {
		t.Fatalf("DataDir = %q, want absolute %q", cfg.DataDir, want)
	}
}

func TestParseConfigRejectsInvalidValues(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want string
	}{
		{"zero max torrents", []string{"-max-torrents", "0"}, "-max-torrents must be at least 1"},
		{"zero handshake timeout", []string{"-handshake-timeout", "0s"}, "-handshake-timeout must be positive"},
		{"zero buffer", []string{"-max-buffer-bytes", "0"}, "-max-buffer-bytes must be positive"},
		{"negative buffer", []string{"-max-buffer-bytes", "-1"}, "-max-buffer-bytes must be positive"},
		{"removed lease flag", []string{"-lease-duration", "60s"}, "flag provided but not defined"},
		{"removed cache-dir flag", []string{"-cache-dir", testDataDir}, "flag provided but not defined"},
		{"zero download limit", []string{"-global-download-bytes-per-sec", "0"}, "-global-download-bytes-per-sec must be positive"},
		{"negative upload limit", []string{"-global-upload-bytes-per-sec", "-5"}, "-global-upload-bytes-per-sec must be positive"},
		{"min int64 download limit", []string{"-global-download-bytes-per-sec", "-9223372036854775808"}, "-global-download-bytes-per-sec must be positive"},
		{"non-numeric upload limit", []string{"-global-upload-bytes-per-sec", "25MiB"}, "invalid value"},
		{"hostname bt listen", []string{"-listen", "localhost:6881"}, "host must be an IP literal"},
		{"empty host bt listen", []string{"-listen", ":6881"}, "host must be an IP literal"},
		{"bt listen without port", []string{"-listen", "127.0.0.1"}, "must be host:port"},
		{"bt listen port zero", []string{"-listen", "127.0.0.1:0"}, "port must be an integer from 1 to 65535"},
		{"bt listen port too large", []string{"-listen", "127.0.0.1:65536"}, "port must be an integer from 1 to 65535"},
		{"api unspecified v4", []string{"-api-listen", "0.0.0.0:51414"}, "not an unspecified address"},
		{"api unspecified v6", []string{"-api-listen", "[::]:51414"}, "not an unspecified address"},
		{"api hostname", []string{"-api-listen", "wg0:51414"}, "host must be an IP literal"},
		{"api empty host", []string{"-api-listen", ":51414"}, "host must be an IP literal"},
		{"metrics zero port", []string{"-metrics-listen", "0.0.0.0:0"}, "port must be an integer from 1 to 65535"},
		{"metrics hostname", []string{"-metrics-listen", "localhost:9100"}, "host must be an IP literal"},
		{"empty allowlist", []string{"-allow", ""}, "at least one allowed peer CIDR"},
		{"malformed allowlist", []string{"-allow", "not-a-cidr"}, "invalid allowed peer CIDR"},
		{"allow all v4", []string{"-allow", "0.0.0.0/0"}, "matches every address"},
		{"allow all v6", []string{"-allow", "::/0"}, "matches every address"},
		{"allow ipv4-mapped catch-all", []string{"-allow", "::ffff:0:0/96"}, "matches every IPv4 address"},
		{"metrics equals bt listen", []string{"-listen", "127.0.0.1:9100", "-metrics-listen", "127.0.0.1:9100"}, "both use 127.0.0.1:9100"},
		{"api equals bt listen", []string{"-api-listen", "127.0.0.1:6881"}, "both use 127.0.0.1:6881"},
		{"unexpected positional", []string{"extra"}, "unexpected arguments: extra"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			args := append(append([]string{}, requiredArgs...), tt.args...)
			_, err := ParseConfig(args, &bytes.Buffer{})
			if err == nil {
				t.Fatalf("ParseConfig(%q) succeeded, want error containing %q", args, tt.want)
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("error = %q, want substring %q", err, tt.want)
			}
		})
	}
}

func TestParseConfigFlagErrorsAreMarked(t *testing.T) {
	var out bytes.Buffer
	_, err := ParseConfig([]string{"-max-torrents", "abc"}, &out)
	var parseErr flagParseError
	if !errors.As(err, &parseErr) {
		t.Fatalf("error = %v, want flagParseError", err)
	}
	if out.Len() == 0 {
		t.Fatal("flag package did not write the parse error to output")
	}

	out.Reset()
	_, err = ParseConfig([]string{"-h"}, &out)
	if !errors.Is(err, flag.ErrHelp) {
		t.Fatalf("-h error = %v, want flag.ErrHelp", err)
	}
	if !strings.Contains(out.String(), "-api-listen") {
		t.Fatalf("usage does not list -api-listen: %q", out.String())
	}
}

func TestValidateAcceptsAddressForms(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*Config)
	}{
		{"bt wildcard v4", func(c *Config) { c.BitTorrentListenAddr = "0.0.0.0:51413" }},
		{"bt wildcard v6", func(c *Config) { c.BitTorrentListenAddr = "[::]:51413" }},
		{"api wireguard address", func(c *Config) { c.ControlAPIListenAddr = "10.20.0.1:51414" }},
		{"api loopback", func(c *Config) { c.ControlAPIListenAddr = "127.0.0.1:51414" }},
		{"metrics ipv6 loopback", func(c *Config) { c.MetricsListenAddr = "[::1]:9100" }},
		{"metrics private ipv4", func(c *Config) { c.MetricsListenAddr = "10.20.0.2:9100" }},
		{"metrics wildcard ipv4", func(c *Config) { c.MetricsListenAddr = "0.0.0.0:9100" }},
		{"metrics wildcard ipv6", func(c *Config) { c.MetricsListenAddr = "[::]:9100" }},
		{"metrics wider loopback", func(c *Config) { c.MetricsListenAddr = "127.0.0.2:9100" }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := validConfig()
			tt.mutate(&cfg)
			if err := cfg.Validate(); err != nil {
				t.Fatalf("Validate() = %v, want nil", err)
			}
		})
	}
}

func TestValidateReportsAllInvalidFields(t *testing.T) {
	cfg := validConfig()
	cfg.DataDir = ""
	cfg.MaxActiveTorrents = 0
	cfg.MaxBufferBytes = 0
	cfg.MetricsListenAddr = "10.0.0.1:0"
	err := cfg.Validate()
	if err == nil {
		t.Fatal("Validate() accepted four invalid fields")
	}
	for _, want := range []string{"-data-dir", "-max-torrents", "-max-buffer-bytes", "-metrics-listen"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %s", err, want)
		}
	}
}

func TestMaxBufferBytesBlockBoundary(t *testing.T) {
	below := validConfig()
	below.MaxBufferBytes = pieceBlockSize - 1
	err := below.Validate()
	if err == nil || !strings.Contains(err.Error(), "-max-buffer-bytes must be at least one piece block") {
		t.Fatalf("Validate() with %d bytes = %v, want one-block error", below.MaxBufferBytes, err)
	}
	if _, berr := newPieceBuffer(below.MaxBufferBytes, t.TempDir()); berr == nil {
		t.Fatalf("newPieceBuffer(%d) accepted a size Validate rejects", below.MaxBufferBytes)
	}

	exact := validConfig()
	exact.MaxBufferBytes = pieceBlockSize
	if err := exact.Validate(); err != nil {
		t.Fatalf("Validate() with exactly one block = %v, want nil", err)
	}
	b, err := newPieceBuffer(exact.MaxBufferBytes, t.TempDir())
	if err != nil {
		t.Fatalf("newPieceBuffer(%d) = %v, want nil", exact.MaxBufferBytes, err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestZeroConfigReportsEveryRequiredAddressAndDataDir(t *testing.T) {
	err := (Config{}).Validate()
	if err == nil {
		t.Fatal("zero Config passed validation")
	}
	for _, want := range []string{"-listen is required", "-api-listen is required", "-data-dir is required"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not contain %q", err, want)
		}
	}
}

func TestValidateRejectsIPv4MappedCatchAllMasters(t *testing.T) {
	// Go's net.IPNet.Contains matches IPv4 addresses through the mapped /96 mask bits, so
	// ::ffff:0:0/96 is an all-IPv4 allowlist entry that the /0 check alone does not catch.
	_, mapped, err := net.ParseCIDR("::ffff:0:0/96")
	if err != nil {
		t.Fatal(err)
	}
	if !mapped.Contains(net.ParseIP("1.2.3.4")) {
		t.Fatal("precondition: ::ffff:0:0/96 no longer contains IPv4 addresses; revisit this check")
	}

	tests := []struct {
		name    string
		allow   string
		wantErr bool
	}{
		{"mapped /96", "::ffff:0:0/96", true},
		{"mapped /96 with host bits", "::ffff:10.1.2.3/96", true},
		{"mapped /96 among valid masters", "127.0.0.1/32,::ffff:0:0/96", true},
		{"mapped /104 is the IPv4 /8 10.0.0.0/8", "::ffff:10.0.0.0/104", false},
		{"mapped /97 is the IPv4 half 0.0.0.0/1", "::ffff:0:0/97", false},
		{"IPv4 /8", "10.0.0.0/8", false},
		{"IPv6 /32", "2001:db8::/32", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			masters, err := parseCIDRs(tt.allow)
			if err != nil {
				t.Fatal(err)
			}
			cfg := validConfig()
			cfg.MasterAllowlist = masters
			err = cfg.Validate()
			if tt.wantErr && (err == nil || !strings.Contains(err.Error(), "matches every IPv4 address")) {
				t.Fatalf("Validate() = %v, want IPv4-mapped catch-all error", err)
			}
			if !tt.wantErr && err != nil {
				t.Fatalf("Validate() = %v, want nil", err)
			}
		})
	}
}
