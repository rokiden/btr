package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const (
	defaultMetricsListen             = "127.0.0.1:9100"
	defaultMasterAllowlist           = "127.0.0.1/32,::1/128"
	defaultMaxActiveTorrents         = 8
	defaultHandshakeTimeout          = 5 * time.Second
	defaultMaxBufferBytes            = 256 << 20 // 256 MiB
	defaultGlobalDownloadBytesPerSec = 25 << 20  // 25 MiB/s public download cap
	defaultGlobalUploadBytesPerSec   = 50 << 20  // 50 MiB/s master upload cap
)

// Config holds validated application settings. The metrics listener defaults to loopback but can bind
// any explicit IP address.
// Lease durations are not configured here: each control API request supplies its own. The two global
// peer-data limits are bytes per second; each is one limiter shared by all peer connections (see
// wireGlobalRateLimits).
type Config struct {
	BitTorrentListenAddr      string
	ControlAPIListenAddr      string
	DataDir                   string
	MetricsListenAddr         string
	MasterAllowlist           []*net.IPNet
	MaxActiveTorrents         int
	HandshakeTimeout          time.Duration
	MaxBufferBytes            int64
	GlobalDownloadBytesPerSec int64
	GlobalUploadBytesPerSec   int64
	ClientDebug               bool
	WireDebug                 bool

	// disableDHT keeps deterministic tests from contacting public DHT bootstrap nodes. It is
	// unexported and has no flag; production configurations leave DHT enabled.
	disableDHT bool
	// disableAcceptRateLimiting keeps loopback tests from banning 127.0.0.0/24 when a readiness probe
	// or an unregistered handshake closes. It is unexported and has no flag; production leaves the
	// library accept rate limiter enabled.
	disableAcceptRateLimiting bool
}

// DefaultConfig returns the default configuration. BitTorrentListenAddr, ControlAPIListenAddr, and
// DataDir have no default: they are left empty and Validate reports them as required. The metrics
// listener defaults to loopback but is configurable; the master allowlist defaults to loopback, and the
// buffer and global limits follow the recommended profile in the longer research document.
func DefaultConfig() Config {
	masters, err := parseCIDRs(defaultMasterAllowlist)
	if err != nil {
		panic(fmt.Sprintf("default master allowlist is invalid: %v", err))
	}
	return Config{
		MetricsListenAddr:         defaultMetricsListen,
		MasterAllowlist:           masters,
		MaxActiveTorrents:         defaultMaxActiveTorrents,
		HandshakeTimeout:          defaultHandshakeTimeout,
		MaxBufferBytes:            defaultMaxBufferBytes,
		GlobalDownloadBytesPerSec: defaultGlobalDownloadBytesPerSec,
		GlobalUploadBytesPerSec:   defaultGlobalUploadBytesPerSec,
	}
}

// flagParseError marks errors returned by the flag package, which has already printed them.
type flagParseError struct {
	err error
}

func (e flagParseError) Error() string { return e.err.Error() }
func (e flagParseError) Unwrap() error { return e.err }

// ParseConfig parses command-line arguments over the defaults and validates the result. Usage and
// flag parse errors are written to output.
func ParseConfig(args []string, output io.Writer) (Config, error) {
	cfg := DefaultConfig()
	allow := defaultMasterAllowlist

	fs := flag.NewFlagSet("btr", flag.ContinueOnError)
	fs.SetOutput(output)
	fs.StringVar(&cfg.BitTorrentListenAddr, "listen", cfg.BitTorrentListenAddr, "required: BitTorrent TCP listen address as IP:port (IP literal; 0.0.0.0:port for all IPv4 interfaces)")
	fs.StringVar(&cfg.ControlAPIListenAddr, "api-listen", cfg.ControlAPIListenAddr, "required: control API address as IP:port; must be a specific WireGuard interface address")
	fs.StringVar(&cfg.DataDir, "data-dir", cfg.DataDir, "required: existing dedicated directory used directly for piece-buffer cache.bin and torrent completion database; cleaned at startup")
	fs.StringVar(&cfg.MetricsListenAddr, "metrics-listen", cfg.MetricsListenAddr, "metrics address as IP:port (IP literal; default is loopback)")
	fs.StringVar(&allow, "allow", allow, "comma-separated master peer CIDRs (also the control API allowlist)")
	fs.IntVar(&cfg.MaxActiveTorrents, "max-torrents", cfg.MaxActiveTorrents, "maximum active torrents")
	fs.DurationVar(&cfg.HandshakeTimeout, "handshake-timeout", cfg.HandshakeTimeout, "library handshake timeout; slot holds add one second")
	fs.Int64Var(&cfg.MaxBufferBytes, "max-buffer-bytes", cfg.MaxBufferBytes, "hard cap on disk-backed piece buffer bytes across all torrents")
	fs.Int64Var(&cfg.GlobalDownloadBytesPerSec, "global-download-bytes-per-sec", cfg.GlobalDownloadBytesPerSec, "global peer download limit, shared by master and swarm peers")
	fs.Int64Var(&cfg.GlobalUploadBytesPerSec, "global-upload-bytes-per-sec", cfg.GlobalUploadBytesPerSec, "global upload limit for piece data sent to masters")
	fs.BoolVar(&cfg.ClientDebug, "debug", cfg.ClientDebug, "enable anacrolix debug logs")
	fs.BoolVar(&cfg.WireDebug, "wire-debug", cfg.WireDebug, "log each peer-wire message without payload contents")

	if err := fs.Parse(args); err != nil {
		return Config{}, flagParseError{err: err}
	}
	if fs.NArg() > 0 {
		return Config{}, flagParseError{err: fmt.Errorf("unexpected arguments: %s", strings.Join(fs.Args(), " "))}
	}

	masters, err := parseCIDRs(allow)
	if err != nil {
		return Config{}, fmt.Errorf("-allow: %w", err)
	}
	cfg.MasterAllowlist = masters
	if strings.TrimSpace(cfg.DataDir) != "" {
		abs, err := filepath.Abs(cfg.DataDir)
		if err != nil {
			return Config{}, fmt.Errorf("-data-dir: %w", err)
		}
		cfg.DataDir = abs
	}

	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// Validate reports every invalid field in one joined error. A nil result means the config is usable.
func (c Config) Validate() error {
	var errs []error

	btIP, btPort, btErr := parseIPPort("-listen", c.BitTorrentListenAddr)
	if btErr != nil {
		errs = append(errs, btErr)
	}
	apiIP, apiPort, apiErr := parseIPPort("-api-listen", c.ControlAPIListenAddr)
	if apiErr != nil {
		errs = append(errs, apiErr)
	} else if apiIP.IsUnspecified() {
		errs = append(errs, fmt.Errorf("-api-listen %s: must bind the WireGuard interface address, not an unspecified address", c.ControlAPIListenAddr))
	}
	metricsIP, metricsPort, metricsErr := parseIPPort("-metrics-listen", c.MetricsListenAddr)
	if metricsErr != nil {
		errs = append(errs, metricsErr)
	}
	if strings.TrimSpace(c.DataDir) == "" {
		errs = append(errs, errors.New("-data-dir is required: pass an explicit existing directory path"))
	}
	if btErr == nil && apiErr == nil && metricsErr == nil {
		// Exact duplicate endpoints are rejected here; overlapping wildcard binds are left to the OS.
		seen := map[string]string{}
		for _, endpoint := range []struct {
			flag string
			ip   net.IP
			port int
		}{
			{"-listen", btIP, btPort},
			{"-api-listen", apiIP, apiPort},
			{"-metrics-listen", metricsIP, metricsPort},
		} {
			key := net.JoinHostPort(endpoint.ip.String(), strconv.Itoa(endpoint.port))
			if other, ok := seen[key]; ok {
				errs = append(errs, fmt.Errorf("%s and %s both use %s", other, endpoint.flag, key))
			}
			seen[key] = endpoint.flag
		}
	}

	if len(c.MasterAllowlist) == 0 {
		errs = append(errs, errors.New("-allow: at least one master CIDR is required"))
	}
	for _, network := range c.MasterAllowlist {
		if network == nil {
			errs = append(errs, errors.New("-allow: nil master CIDR"))
			continue
		}
		ones, bits := network.Mask.Size()
		switch {
		case ones == 0:
			errs = append(errs, fmt.Errorf("-allow %s: matches every address; masters must be listed explicitly", network))
		case bits == 128 && ones == 96 && network.IP.To4() != nil:
			// An IPv4-mapped prefix matches IPv4 addresses using its last 32 mask bits, so /96 is all of IPv4.
			errs = append(errs, fmt.Errorf("-allow %s: IPv4-mapped /96 matches every IPv4 address; list IPv4 masters as IPv4 CIDRs", network))
		}
	}

	if c.MaxActiveTorrents < 1 {
		errs = append(errs, fmt.Errorf("-max-torrents must be at least 1, got %d", c.MaxActiveTorrents))
	}
	if c.HandshakeTimeout <= 0 {
		errs = append(errs, fmt.Errorf("-handshake-timeout must be positive, got %s", c.HandshakeTimeout))
	}
	if c.MaxBufferBytes <= 0 {
		errs = append(errs, fmt.Errorf("-max-buffer-bytes must be positive, got %d", c.MaxBufferBytes))
	} else if c.MaxBufferBytes < pieceBlockSize {
		errs = append(errs, fmt.Errorf("-max-buffer-bytes must be at least one piece block (%d bytes), got %d", pieceBlockSize, c.MaxBufferBytes))
	}
	if c.GlobalDownloadBytesPerSec <= 0 {
		errs = append(errs, fmt.Errorf("-global-download-bytes-per-sec must be positive, got %d", c.GlobalDownloadBytesPerSec))
	}
	if c.GlobalUploadBytesPerSec <= 0 {
		errs = append(errs, fmt.Errorf("-global-upload-bytes-per-sec must be positive, got %d", c.GlobalUploadBytesPerSec))
	}

	return errors.Join(errs...)
}

// parseIPPort splits addr into an IP literal and a non-zero port. Hostnames and empty hosts are
// rejected so that bind targets are explicit. An empty addr means the flag was not set.
func parseIPPort(flagName, addr string) (net.IP, int, error) {
	if addr == "" {
		return nil, 0, fmt.Errorf("%s is required: pass an explicit IP:port", flagName)
	}
	host, portText, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, 0, fmt.Errorf("%s %q: must be host:port: %w", flagName, addr, err)
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return nil, 0, fmt.Errorf("%s %q: host must be an IP literal", flagName, addr)
	}
	port, err := strconv.Atoi(portText)
	if err != nil || port < 1 || port > 65535 {
		return nil, 0, fmt.Errorf("%s %q: port must be an integer from 1 to 65535", flagName, addr)
	}
	return ip, port, nil
}

// masterAllowlistString renders the parsed allowlist for logs.
func (c Config) masterAllowlistString() string {
	items := make([]string, 0, len(c.MasterAllowlist))
	for _, network := range c.MasterAllowlist {
		items = append(items, network.String())
	}
	return strings.Join(items, ",")
}
