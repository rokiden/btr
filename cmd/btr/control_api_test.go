package main

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/anacrolix/torrent/metainfo"
)

const (
	testMasterRemote = "127.0.0.1:50000"
	// testLeaseSeconds matches testLeaseDuration.
	testLeaseSeconds    = 300
	testMasterBody      = `{"trackers":[["https://a.example/announce"],["udp://b.example:6969"]],"lease_seconds":300}`
	testReplacementBody = `{"trackers":[["https://new.example/announce"]],"lease_seconds":300}`
	jsonContentType     = "application/json"
)

type controlFixture struct {
	registry *torrentRegistry
	buffer   *pieceBuffer
	srv      *http.Server
	clock    *fakeClock
}

// newControlFixture serves the control API over a registry on a fake clock. allow is a CIDR list.
func newControlFixture(t *testing.T, blocks, maxTorrents int, allow string) *controlFixture {
	t.Helper()
	clock := newFakeClock()
	f := newRegistryFixtureWith(t, newIsolatedClientConfig(t.TempDir(), nil, false, false), blocks, maxTorrents, clock)
	allowed, err := parseCIDRs(allow)
	if err != nil {
		t.Fatal(err)
	}
	return &controlFixture{
		registry: f.registry,
		buffer:   f.buffer,
		srv:      newControlServer(f.registry, allowed),
		clock:    clock,
	}
}

// send issues a request through the control API handler. An empty contentType sends no header.
func (f *controlFixture) send(t *testing.T, method, path, body, remote, contentType string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.RemoteAddr = remote
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	rec := httptest.NewRecorder()
	f.srv.Handler.ServeHTTP(rec, req)
	return rec
}

// do sends a request from the master with a JSON Content-Type.
func (f *controlFixture) do(t *testing.T, method, path, body, remote string) *httptest.ResponseRecorder {
	t.Helper()
	return f.send(t, method, path, body, remote, jsonContentType)
}

func (f *controlFixture) put(t *testing.T, hashText, body string) *httptest.ResponseRecorder {
	t.Helper()
	return f.do(t, http.MethodPut, torrentsPathPrefix+hashText, body, testMasterRemote)
}

func hashHex(h metainfo.Hash) string {
	return hex.EncodeToString(h[:])
}

func requireStatus(t *testing.T, rec *httptest.ResponseRecorder, want int) {
	t.Helper()
	if rec.Code != want {
		t.Fatalf("status = %d, want %d; body %s", rec.Code, want, rec.Body.String())
	}
	if got := rec.Header().Get("Content-Type"); got != jsonContentType {
		t.Fatalf("Content-Type = %q, want application/json", got)
	}
	if !json.Valid(rec.Body.Bytes()) {
		t.Fatalf("response body is not JSON: %s", rec.Body.String())
	}
}

func decodeUpsertResponse(t *testing.T, rec *httptest.ResponseRecorder) upsertResponse {
	t.Helper()
	var resp upsertResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode success body %s: %v", rec.Body.String(), err)
	}
	return resp
}

// requireExactKeys fails unless the success body has exactly the given top-level keys.
func requireExactKeys(t *testing.T, rec *httptest.ResponseRecorder, keys ...string) {
	t.Helper()
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &fields); err != nil {
		t.Fatal(err)
	}
	if len(fields) != len(keys) {
		t.Fatalf("response keys = %v, want %v", fields, keys)
	}
	for _, k := range keys {
		if _, ok := fields[k]; !ok {
			t.Fatalf("response missing %q: %s", k, rec.Body.String())
		}
	}
}

// decodeErrorMessage returns the message of an error response.
func decodeErrorMessage(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	var e errorResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &e); err != nil {
		t.Fatalf("decode error body %s: %v", rec.Body.String(), err)
	}
	return e.Error
}

// requireNoSessions fails if the registry holds any session, for rejected requests.
func (f *controlFixture) requireNoSessions(t *testing.T) {
	t.Helper()
	if n := f.registry.Len(); n != 0 {
		t.Fatalf("registry has %d sessions, want 0", n)
	}
}

func TestControlCreateThenRetryAndRenewKeepSession(t *testing.T) {
	f := newControlFixture(t, 4, 2, "127.0.0.0/8")
	h := testInfoHash(0x71)

	rec := f.put(t, hashHex(h), testMasterBody)
	requireStatus(t, rec, http.StatusCreated)
	requireExactKeys(t, rec, "info_hash", "created", "trackers", "lease_seconds", "lease_expires_at")
	resp := decodeUpsertResponse(t, rec)
	if !resp.Created || resp.InfoHash != hashHex(h) || resp.LeaseSeconds != testLeaseSeconds {
		t.Fatalf("create response = %+v", resp)
	}
	if want := f.clock.now.Add(testLeaseDuration); !resp.LeaseExpiresAt.Equal(want) {
		t.Fatalf("lease_expires_at = %s, want %s", resp.LeaseExpiresAt, want)
	}
	requireTrackers(t, mustLookup(t, f.registry, h), [][]string{{"https://a.example/announce"}, {"udp://b.example:6969"}})

	first := mustLookup(t, f.registry, h)
	payload := pattern(testBlock, 9)
	if _, err := testPiece(first.storage, 0, testBlock).WriteAt(payload, 0); err != nil {
		t.Fatal(err)
	}
	before := f.buffer.Stats()

	// A retry after a lost response is a successful no-op apart from renewing the lease.
	f.clock.Advance(time.Minute)
	rec = f.put(t, hashHex(h), testMasterBody)
	requireStatus(t, rec, http.StatusOK)
	resp = decodeUpsertResponse(t, rec)
	if resp.Created {
		t.Fatal("retry reported created")
	}
	if want := f.clock.now.Add(testLeaseDuration); !resp.LeaseExpiresAt.Equal(want) {
		t.Fatalf("renewed lease_expires_at = %s, want %s", resp.LeaseExpiresAt, want)
	}

	// A renewal may request a different lease; the new request's duration is what is granted.
	f.clock.Advance(time.Minute)
	rec = f.do(t, http.MethodPut, torrentsPathPrefix+hashHex(h),
		`{"trackers":[["https://a.example/announce"],["udp://b.example:6969"]],"lease_seconds":600}`, testMasterRemote)
	requireStatus(t, rec, http.StatusOK)
	resp = decodeUpsertResponse(t, rec)
	if resp.LeaseSeconds != 600 || !resp.LeaseExpiresAt.Equal(f.clock.now.Add(600*time.Second)) {
		t.Fatalf("renewal with lease_seconds 600 = %+v", resp)
	}

	again := mustLookup(t, f.registry, h)
	if again != first || again.torrent != first.torrent || again.storage != first.storage {
		t.Fatal("retry replaced the session, torrent, or storage handle")
	}
	if got := f.buffer.Stats(); got != before {
		t.Fatalf("buffer stats changed on retry: %+v -> %+v", before, got)
	}
	got := make([]byte, testBlock)
	if _, err := testPiece(first.storage, 0, testBlock).ReadAt(got, 0); err != nil && err != io.EOF {
		t.Fatal(err)
	}
	if string(got) != string(payload) {
		t.Fatal("piece data changed on retry")
	}
	if f.registry.Len() != 1 {
		t.Fatalf("Len = %d, want 1", f.registry.Len())
	}
}

func TestControlUpdateReplacesTrackers(t *testing.T) {
	f := newControlFixture(t, 4, 2, "127.0.0.0/8")
	h := testInfoHash(0x72)
	requireStatus(t, f.put(t, hashHex(h), testMasterBody), http.StatusCreated)
	s := mustLookup(t, f.registry, h)

	rec := f.put(t, hashHex(h), testReplacementBody)
	requireStatus(t, rec, http.StatusOK)
	resp := decodeUpsertResponse(t, rec)
	if want := [][]string{{"https://new.example/announce"}}; !reflect.DeepEqual(resp.Trackers, want) {
		t.Fatalf("response trackers = %v, want %v", resp.Trackers, want)
	}
	requireTrackers(t, s, [][]string{{"https://new.example/announce"}})

	// An explicit empty list removes every tracker and is encoded as [], not null.
	rec = f.put(t, hashHex(h), `{"trackers":[],"lease_seconds":300}`)
	requireStatus(t, rec, http.StatusOK)
	if !strings.Contains(rec.Body.String(), `"trackers":[]`) {
		t.Fatalf("empty list response = %s, want trackers []", rec.Body.String())
	}
	if got := s.Trackers(); len(got) != 0 {
		t.Fatalf("session trackers after empty list = %v, want none", got)
	}

	// An empty tier inside the list is accepted and echoed as [].
	rec = f.put(t, hashHex(h), `{"trackers":[[],["https://tier.example/announce"]],"lease_seconds":300}`)
	requireStatus(t, rec, http.StatusOK)
	if !strings.Contains(rec.Body.String(), `"trackers":[[],["https://tier.example/announce"]]`) {
		t.Fatalf("empty tier response = %s", rec.Body.String())
	}
	if f.registry.Len() != 1 {
		t.Fatalf("Len = %d after updates, want 1", f.registry.Len())
	}
}

func TestControlLeaseSecondsIsRequiredPositiveAndBounded(t *testing.T) {
	f := newControlFixture(t, 4, 8, "127.0.0.0/8")
	invalid := []struct {
		name, body, want string
	}{
		{"missing", `{"trackers":[]}`, `"lease_seconds" is required`},
		{"null", `{"trackers":[],"lease_seconds":null}`, `"lease_seconds" is required`},
		{"zero", `{"trackers":[],"lease_seconds":0}`, "must be a positive integer, got 0"},
		{"negative", `{"trackers":[],"lease_seconds":-1}`, "must be a positive integer, got -1"},
		{"fractional", `{"trackers":[],"lease_seconds":1.5}`, `invalid value for "lease_seconds"`},
		{"exponent", `{"trackers":[],"lease_seconds":1e3}`, `invalid value for "lease_seconds"`},
		{"quoted number", `{"trackers":[],"lease_seconds":"300"}`, `invalid value for "lease_seconds"`},
		{"boolean", `{"trackers":[],"lease_seconds":true}`, `invalid value for "lease_seconds"`},
		{"array", `{"trackers":[],"lease_seconds":[300]}`, `invalid value for "lease_seconds"`},
		{"beyond int64", `{"trackers":[],"lease_seconds":99999999999999999999}`, `invalid value for "lease_seconds"`},
		{"beyond duration", `{"trackers":[],"lease_seconds":9223372037}`, `must be at most 9223372036, got 9223372037`},
		{"legacy name", `{"trackers":[],"lease":300}`, "unknown field"},
		{"duration name", `{"trackers":[],"lease_duration":300}`, "unknown field"},
	}
	h := testInfoHash(0x73)
	for _, tt := range invalid {
		t.Run(tt.name, func(t *testing.T) {
			rec := f.put(t, hashHex(h), tt.body)
			requireStatus(t, rec, http.StatusBadRequest)
			if msg := decodeErrorMessage(t, rec); !strings.Contains(msg, tt.want) {
				t.Fatalf("error %q, want it to mention %q", msg, tt.want)
			}
		})
	}
	f.requireNoSessions(t)

	// The smallest and largest representable leases are accepted. Their deadlines are now plus the
	// requested duration, computed without overflow.
	rec := f.put(t, hashHex(testInfoHash(0x74)), `{"trackers":[],"lease_seconds":1}`)
	requireStatus(t, rec, http.StatusCreated)
	if resp := decodeUpsertResponse(t, rec); resp.LeaseSeconds != 1 || !resp.LeaseExpiresAt.Equal(f.clock.now.Add(time.Second)) {
		t.Fatalf("lease_seconds 1 response = %+v", resp)
	}

	maxBody := fmt.Sprintf(`{"trackers":[],"lease_seconds":%d}`, maxLeaseSeconds)
	rec = f.put(t, hashHex(testInfoHash(0x75)), maxBody)
	requireStatus(t, rec, http.StatusCreated)
	resp := decodeUpsertResponse(t, rec)
	if resp.LeaseSeconds != maxLeaseSeconds {
		t.Fatalf("max lease_seconds = %d, want %d", resp.LeaseSeconds, maxLeaseSeconds)
	}
	if want := f.clock.now.Add(time.Duration(maxLeaseSeconds) * time.Second); !resp.LeaseExpiresAt.Equal(want) {
		t.Fatalf("max lease deadline = %s, want %s", resp.LeaseExpiresAt, want)
	}
}

func TestControlRejectsInvalidHash(t *testing.T) {
	f := newControlFixture(t, 4, 4, "127.0.0.0/8")
	valid := hashHex(testInfoHash(0x76))
	for name, hash := range map[string]string{
		"too short":      valid[:39],
		"too long":       valid + "0",
		"non-hex":        strings.Repeat("zz", 20),
		"all zero":       strings.Repeat("00", 20),
		"v2 length hash": strings.Repeat("ab", 32),
	} {
		t.Run(name, func(t *testing.T) {
			rec := f.put(t, hash, testMasterBody)
			requireStatus(t, rec, http.StatusBadRequest)
			if !strings.Contains(rec.Body.String(), "invalid info hash") {
				t.Fatalf("response %s", rec.Body.String())
			}
		})
	}
	f.requireNoSessions(t)

	// Hex case is not significant; the response reports the canonical lowercase form.
	rec := f.put(t, strings.ToUpper(valid), testMasterBody)
	requireStatus(t, rec, http.StatusCreated)
	if got := decodeUpsertResponse(t, rec).InfoHash; got != valid {
		t.Fatalf("info_hash = %s, want canonical %s", got, valid)
	}
}

func TestControlRejectsInvalidBodyWithoutCreatingSession(t *testing.T) {
	cases := map[string]string{
		"empty body":           "",
		"whitespace only":      "  \n",
		"malformed JSON":       `{"trackers":[`,
		"top-level null":       `null`,
		"top-level array":      `[]`,
		"missing trackers":     `{"lease_seconds":300}`,
		"null trackers":        `{"trackers":null,"lease_seconds":300}`,
		"string trackers":      `{"trackers":"https://a.example/announce","lease_seconds":300}`,
		"non-string tracker":   `{"trackers":[["https://a.example/announce", 5]],"lease_seconds":300}`,
		"trailing garbage":     `{"trackers":[],"lease_seconds":300} x`,
		"second object":        `{"trackers":[],"lease_seconds":300} {"trackers":[],"lease_seconds":300}`,
		"unknown field":        `{"trackers":[],"lease_seconds":300,"extra":true}`,
		"ftp scheme":           `{"trackers":[["ftp://a.example/x"]],"lease_seconds":300}`,
		"ws scheme":            `{"trackers":[["ws://a.example/x"]],"lease_seconds":300}`,
		"empty tracker URL":    `{"trackers":[[""]],"lease_seconds":300}`,
		"tracker without host": `{"trackers":[["https://"]],"lease_seconds":300}`,
		"tracker userinfo":     `{"trackers":[["https://user:pass@a.example/announce"]],"lease_seconds":300}`,
		"unparseable tracker":  `{"trackers":[["http://[::1"]],"lease_seconds":300}`,
		"one bad in a tier":    `{"trackers":[["https://a.example/announce","gopher://b.example"]],"lease_seconds":300}`,
	}
	f := newControlFixture(t, 4, 4, "127.0.0.0/8")
	h := testInfoHash(0x77)
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			requireStatus(t, f.put(t, hashHex(h), body), http.StatusBadRequest)
		})
	}
	f.requireNoSessions(t)
}

func TestControlInvalidUpdateLeavesSessionUnchanged(t *testing.T) {
	f := newControlFixture(t, 4, 4, "127.0.0.0/8")
	h := testInfoHash(0x78)
	requireStatus(t, f.put(t, hashHex(h), testMasterBody), http.StatusCreated)
	s := mustLookup(t, f.registry, h)
	lease := sessionLease(s)

	f.clock.Advance(time.Minute)
	for _, body := range []string{
		`{"trackers":["https://bad.example/announce"],"lease_seconds":60}`,
		`{"trackers":[["ftp://bad.example/x"]],"lease_seconds":60}`,
		`{"trackers":[["https://user:pass@bad.example/announce"]],"lease_seconds":60}`,
		`{"trackers":[],"lease_seconds":0}`,
		`{"trackers":[],"lease_seconds":9223372037}`,
		`{"trackers":[]}`,
	} {
		requireStatus(t, f.put(t, hashHex(h), body), http.StatusBadRequest)
	}

	requireTrackers(t, s, [][]string{{"https://a.example/announce"}, {"udp://b.example:6969"}})
	if got := sessionLease(s); !got.Equal(lease) {
		t.Fatalf("rejected update changed the lease: %s -> %s", lease, got)
	}
}

// sessionLease returns the session's lease deadline under the registry lock.
func sessionLease(s *torrentSession) time.Time {
	s.registry.mu.Lock()
	defer s.registry.mu.Unlock()
	return s.leaseExpires
}

func TestControlRejectsOversizedBody(t *testing.T) {
	f := newControlFixture(t, 4, 4, "127.0.0.0/8")
	h := testInfoHash(0x79)

	// A body of exactly the limit is accepted; one byte more is rejected.
	base := `{"trackers":[],"lease_seconds":300}`
	exact := base + strings.Repeat(" ", maxUpsertBodyBytes-len(base))
	requireStatus(t, f.put(t, hashHex(h), exact), http.StatusCreated)

	h2 := testInfoHash(0x7a)
	tracker := strings.Repeat("a", maxUpsertBodyBytes)
	oversized := `{"trackers":[["https://` + tracker + `.example/"]],"lease_seconds":300}`
	requireStatus(t, f.put(t, hashHex(h2), oversized), http.StatusRequestEntityTooLarge)
	trailing := base + strings.Repeat(" ", maxUpsertBodyBytes)
	requireStatus(t, f.put(t, hashHex(h2), trailing), http.StatusRequestEntityTooLarge)
	if f.registry.Len() != 1 {
		t.Fatalf("Len = %d, want 1 (only the in-limit create)", f.registry.Len())
	}
	if _, ok := f.registry.Lookup(h2); ok {
		t.Fatal("oversized request created a session")
	}
}

func TestControlRequiresJSONContentType(t *testing.T) {
	f := newControlFixture(t, 4, 4, "127.0.0.0/8")
	h := testInfoHash(0x7b)
	path := torrentsPathPrefix + hashHex(h)

	for name, contentType := range map[string]string{
		"missing":    "",
		"text/plain": "text/plain",
		"form":       "application/x-www-form-urlencoded",
		"malformed":  ";;;",
	} {
		t.Run(name, func(t *testing.T) {
			// The media type is checked before the body, so an invalid body is reported as 415.
			requireStatus(t, f.send(t, http.MethodPut, path, "not json", testMasterRemote, contentType), http.StatusUnsupportedMediaType)
			requireStatus(t, f.send(t, http.MethodPut, path, testMasterBody, testMasterRemote, contentType), http.StatusUnsupportedMediaType)
		})
	}
	f.requireNoSessions(t)

	// Parameters and case do not change the media type.
	requireStatus(t, f.send(t, http.MethodPut, path, testMasterBody, testMasterRemote, "application/json; charset=utf-8"), http.StatusCreated)
	h2 := testInfoHash(0x7c)
	requireStatus(t, f.send(t, http.MethodPut, torrentsPathPrefix+hashHex(h2), testMasterBody, testMasterRemote, "Application/JSON"), http.StatusCreated)
}

func TestControlRejectsUnauthorizedSource(t *testing.T) {
	f := newControlFixture(t, 4, 4, "127.0.0.1/32,::1/128")
	h := testInfoHash(0x7d)

	for _, remote := range []string{"192.0.2.10:4000", "[::2]:4000", "not-an-address", "[fe80::1%eth0]:4000"} {
		requireStatus(t, f.do(t, http.MethodPut, torrentsPathPrefix+hashHex(h), testMasterBody, remote), http.StatusForbidden)
	}
	// Route and method are not revealed to a non-master.
	requireStatus(t, f.send(t, http.MethodGet, "/", "", "192.0.2.10:4000", ""), http.StatusForbidden)
	requireStatus(t, f.send(t, http.MethodDelete, torrentsPathPrefix+hashHex(h), "", "192.0.2.10:4000", ""), http.StatusForbidden)
	f.requireNoSessions(t)

	// Loopback IPv4 and IPv6 are listed.
	requireStatus(t, f.do(t, http.MethodPut, torrentsPathPrefix+hashHex(h), testMasterBody, "127.0.0.1:4000"), http.StatusCreated)
	h2 := testInfoHash(0x7e)
	requireStatus(t, f.do(t, http.MethodPut, torrentsPathPrefix+hashHex(h2), testMasterBody, "[::1]:4000"), http.StatusCreated)
}

func TestControlIPv4MappedAddressMatchesIPv4Allowlist(t *testing.T) {
	f := newControlFixture(t, 4, 4, "127.0.0.1/32")
	h := testInfoHash(0x7f)
	requireStatus(t, f.do(t, http.MethodPut, torrentsPathPrefix+hashHex(h), testMasterBody, "[::ffff:127.0.0.1]:4000"), http.StatusCreated)
	h2 := testInfoHash(0x80)
	requireStatus(t, f.do(t, http.MethodPut, torrentsPathPrefix+hashHex(h2), testMasterBody, "[::ffff:10.0.0.1]:4000"), http.StatusForbidden)
}

func TestControlWrongMethodAndPath(t *testing.T) {
	f := newControlFixture(t, 4, 4, "127.0.0.0/8")
	h := hashHex(testInfoHash(0x81))
	base := torrentsPathPrefix + h

	for _, method := range []string{http.MethodGet, http.MethodPost, http.MethodDelete, http.MethodPatch, http.MethodHead} {
		rec := f.do(t, method, base, testMasterBody, testMasterRemote)
		requireStatus(t, rec, http.StatusMethodNotAllowed)
		if got := rec.Header().Get("Allow"); got != http.MethodPut {
			t.Fatalf("%s: Allow = %q, want PUT", method, got)
		}
	}
	for _, path := range []string{"/", "/torrent/" + h, torrentsPathPrefix, base + "/", base + "/extra", "/metrics"} {
		requireStatus(t, f.do(t, http.MethodPut, path, testMasterBody, testMasterRemote), http.StatusNotFound)
	}
	f.requireNoSessions(t)
}

func TestControlActiveLimit(t *testing.T) {
	f := newControlFixture(t, 4, 1, "127.0.0.0/8")
	a := testInfoHash(0x82)
	b := testInfoHash(0x83)
	requireStatus(t, f.put(t, hashHex(a), testMasterBody), http.StatusCreated)

	rec := f.put(t, hashHex(b), testMasterBody)
	requireStatus(t, rec, http.StatusServiceUnavailable)
	if !strings.Contains(rec.Body.String(), "active torrent limit reached") {
		t.Fatalf("limit response = %s", rec.Body.String())
	}
	if _, ok := f.registry.Lookup(b); ok {
		t.Fatal("request over the limit created a session")
	}

	// A session at the limit is still updatable and renewable.
	requireStatus(t, f.put(t, hashHex(a), testReplacementBody), http.StatusOK)
	if f.registry.Len() != 1 {
		t.Fatalf("Len = %d, want 1", f.registry.Len())
	}

	// Dropping a session frees its slot for a new registration.
	f.registry.Drop(a)
	requireStatus(t, f.put(t, hashHex(b), testMasterBody), http.StatusCreated)
}

func TestControlRegistryClosedIsUnavailable(t *testing.T) {
	f := newControlFixture(t, 4, 4, "127.0.0.0/8")
	f.registry.Close()
	requireStatus(t, f.put(t, hashHex(testInfoHash(0x84)), testMasterBody), http.StatusServiceUnavailable)
}

// TestControlConcurrentSameHashCreatesOnce sends simultaneous PUTs for one hash, each with a distinct
// tracker list and lease. Exactly one must create the session. Every response must describe the
// registration its own request produced: its trackers and deadline must match its body, never a
// mix of two requests.
func TestControlConcurrentSameHashCreatesOnce(t *testing.T) {
	f := newControlFixture(t, 4, 4, "127.0.0.0/8")
	h := testInfoHash(0x85)
	path := torrentsPathPrefix + hashHex(h)

	const n = 16
	type sent struct {
		tracker string
		lease   int64
	}
	requests := make([]sent, n)
	recs := make([]*httptest.ResponseRecorder, n)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range n {
		requests[i] = sent{tracker: fmt.Sprintf("https://t%02d.example/announce", i), lease: int64(100 + i)}
		body := fmt.Sprintf(`{"trackers":[[%q]],"lease_seconds":%d}`, requests[i].tracker, requests[i].lease)
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			req := httptest.NewRequest(http.MethodPut, path, strings.NewReader(body))
			req.RemoteAddr = testMasterRemote
			req.Header.Set("Content-Type", jsonContentType)
			rec := httptest.NewRecorder()
			f.srv.Handler.ServeHTTP(rec, req)
			recs[i] = rec
		}()
	}
	close(start)
	wg.Wait()

	created := 0
	for i, rec := range recs {
		switch rec.Code {
		case http.StatusCreated:
			created++
		case http.StatusOK:
		default:
			t.Fatalf("request %d: status %d, body %s", i, rec.Code, rec.Body.String())
		}
		var resp upsertResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("request %d: decode %s: %v", i, rec.Body.String(), err)
		}
		if resp.Created != (rec.Code == http.StatusCreated) {
			t.Fatalf("request %d: created=%t with status %d", i, resp.Created, rec.Code)
		}
		if want := [][]string{{requests[i].tracker}}; !reflect.DeepEqual(resp.Trackers, want) {
			t.Fatalf("request %d: trackers %v, want its own %v", i, resp.Trackers, want)
		}
		if resp.LeaseSeconds != requests[i].lease || !resp.LeaseExpiresAt.Equal(f.clock.now.Add(time.Duration(requests[i].lease)*time.Second)) {
			t.Fatalf("request %d: lease %d expires %s, want its own lease %d from %s",
				i, resp.LeaseSeconds, resp.LeaseExpiresAt, requests[i].lease, f.clock.now)
		}
	}
	if created != 1 {
		t.Fatalf("%d responses created the session, want exactly 1", created)
	}
	if f.registry.Len() != 1 {
		t.Fatalf("Len = %d, want 1", f.registry.Len())
	}
}

// TestControlAPIOverRealListeners exercises the app's listeners end to end: a real TCP registration,
// a retry, an unknown-hash handshake that must not create a torrent, and a known-hash handshake.
func TestControlAPIOverRealListeners(t *testing.T) {
	cfg := testConfig(t)
	a, err := startApp(cfg, "")
	if err != nil {
		t.Fatalf("startApp: %v", err)
	}
	t.Cleanup(func() { a.Close() })
	waitForListener(t, cfg.ControlAPIListenAddr)
	waitForListener(t, cfg.BitTorrentListenAddr)

	client := &http.Client{Timeout: 5 * time.Second}
	registered := testInfoHash(0x91)
	unknown := testInfoHash(0x92)
	url := "http://" + cfg.ControlAPIListenAddr + torrentsPathPrefix + hashHex(registered)

	before := time.Now()
	resp := doHTTP(t, client, http.MethodPut, url, testMasterBody)
	after := time.Now()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create status = %d, want 201", resp.StatusCode)
	}
	var created upsertResponse
	decodeHTTPJSON(t, resp, &created)
	// The lease deadline is the server clock plus the requested duration, measured around the request.
	lease := time.Duration(testLeaseSeconds) * time.Second
	if lo, hi := before.Add(lease), after.Add(lease); created.LeaseExpiresAt.Before(lo) || created.LeaseExpiresAt.After(hi) {
		t.Fatalf("lease_expires_at = %s, want within [%s, %s]", created.LeaseExpiresAt, lo, hi)
	}

	resp = doHTTP(t, client, http.MethodPut, url, testMasterBody)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("retry status = %d, want 200", resp.StatusCode)
	}
	resp.Body.Close()

	// Unknown-hash handshakes stay non-creating even though the control API is up. The client answers the
	// protocol handshake and then closes the connection for the unloaded hash.
	peer := dialPlaintextHandshake(t, cfg.BitTorrentListenAddr, unknown)
	got := make([]byte, handshakeLen)
	if _, err := io.ReadFull(peer, got); err != nil {
		t.Fatalf("read handshake response for unknown hash: %v", err)
	}
	if _, err := io.ReadFull(peer, make([]byte, 1)); err == nil {
		t.Fatal("unknown-hash handshake left the connection open")
	}
	peer.Close()
	if a.registry.Contains(unknown) {
		t.Fatal("unknown-hash handshake created a session")
	}
	if _, ok := a.client.Torrent(unknown); ok {
		t.Fatal("unknown-hash handshake created a client torrent")
	}
	if a.registry.Len() != 1 {
		t.Fatalf("registry Len = %d, want 1", a.registry.Len())
	}

	// A registered hash is still answered.
	peer = dialPlaintextHandshake(t, cfg.BitTorrentListenAddr, registered)
	defer peer.Close()
	if _, err := io.ReadFull(peer, got); err != nil {
		t.Fatalf("read handshake for registered hash: %v", err)
	}
}

func TestControlAPIRejectsUnauthorizedSourceOverRealListener(t *testing.T) {
	cfg := testConfig(t)
	cfg.MasterAllowlist = mustParseCIDRs(t, "10.0.0.0/8")
	a, err := startApp(cfg, "")
	if err != nil {
		t.Fatalf("startApp: %v", err)
	}
	t.Cleanup(func() { a.Close() })
	waitForListener(t, cfg.ControlAPIListenAddr)

	client := &http.Client{Timeout: 5 * time.Second}
	h := testInfoHash(0x93)
	resp := doHTTP(t, client, http.MethodPut, "http://"+cfg.ControlAPIListenAddr+torrentsPathPrefix+hashHex(h), testMasterBody)
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("status = %d, want 403", resp.StatusCode)
	}
	resp.Body.Close()
	if a.registry.Contains(h) {
		t.Fatal("unauthorized request created a session")
	}
}

func doHTTP(t *testing.T, client *http.Client, method, url, body string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", jsonContentType)
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	return resp
}

func decodeHTTPJSON(t *testing.T, resp *http.Response, v any) {
	t.Helper()
	defer resp.Body.Close()
	if err := json.NewDecoder(resp.Body).Decode(v); err != nil {
		t.Fatalf("decode response: %v", err)
	}
}

func mustLookup(t *testing.T, r *torrentRegistry, h metainfo.Hash) *torrentSession {
	t.Helper()
	s, ok := r.Lookup(h)
	if !ok {
		t.Fatalf("no session for %x", h)
	}
	return s
}

func mustParseCIDRs(t *testing.T, value string) []*net.IPNet {
	t.Helper()
	networks, err := parseCIDRs(value)
	if err != nil {
		t.Fatal(err)
	}
	return networks
}
