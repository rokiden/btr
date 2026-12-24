package main

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"mime"
	"net"
	"net/http"
	"strings"
	"time"
)

const (
	// maxUpsertBodyBytes bounds the PUT body, which carries the complete tracker list.
	maxUpsertBodyBytes = 64 << 10

	controlReadHeaderTimeout = 5 * time.Second
	controlReadTimeout       = 10 * time.Second
	controlWriteTimeout      = 10 * time.Second
	controlIdleTimeout       = 30 * time.Second
	controlMaxHeaderBytes    = 16 << 10

	torrentsPathPrefix = "/torrents/"

	// maxLeaseSeconds is the largest lease_seconds whose duration fits in time.Duration.
	maxLeaseSeconds = int64(math.MaxInt64 / int64(time.Second))
)

// upsertRequest is the PUT /torrents/<hash> body. Both fields are pointers so that a missing or null
// field is distinguishable from an explicit empty list (trackers) or zero (lease_seconds, rejected).
type upsertRequest struct {
	Trackers     *[][]string `json:"trackers"`
	LeaseSeconds *int64      `json:"lease_seconds"`
}

// upsertResponse is returned on every successful PUT. It describes the session as this request left
// it: the trackers and deadline come from the same registration, captured under the registry lock.
type upsertResponse struct {
	InfoHash       string     `json:"info_hash"`
	Created        bool       `json:"created"`
	Trackers       [][]string `json:"trackers"`
	LeaseSeconds   int64      `json:"lease_seconds"`
	LeaseExpiresAt time.Time  `json:"lease_expires_at"`
}

type errorResponse struct {
	Error string `json:"error"`
}

// controlAPI serves the unversioned control API. Every request, whatever its path or method, is first
// checked against the master allowlist by remote IP. The API has no other authentication.
type controlAPI struct {
	registry *torrentRegistry
	allowed  []*net.IPNet
}

// newControlServer returns the control API HTTP server. The caller serves it on the WireGuard-bound
// listener and registers it with the lifecycle.
func newControlServer(registry *torrentRegistry, allowed []*net.IPNet) *http.Server {
	return &http.Server{
		Handler:           &controlAPI{registry: registry, allowed: allowed},
		ReadHeaderTimeout: controlReadHeaderTimeout,
		ReadTimeout:       controlReadTimeout,
		WriteTimeout:      controlWriteTimeout,
		IdleTimeout:       controlIdleTimeout,
		MaxHeaderBytes:    controlMaxHeaderBytes,
	}
}

func (a *controlAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !a.sourceAllowed(r.RemoteAddr) {
		writeError(w, http.StatusForbidden, "source address is not an allowed master")
		return
	}
	hashText, ok := strings.CutPrefix(r.URL.Path, torrentsPathPrefix)
	if !ok || hashText == "" || strings.Contains(hashText, "/") {
		writeError(w, http.StatusNotFound, "no such endpoint; the API provides PUT /torrents/<hash>")
		return
	}
	if r.Method != http.MethodPut {
		w.Header().Set("Allow", http.MethodPut)
		writeError(w, http.StatusMethodNotAllowed, "method not allowed; use PUT")
		return
	}
	if !isJSONContentType(r.Header.Get("Content-Type")) {
		writeError(w, http.StatusUnsupportedMediaType, "Content-Type must be application/json")
		return
	}
	a.upsert(w, r, hashText)
}

// upsert registers or updates the session for hashText. Status codes: 201 when a session is created,
// 200 when an existing session is updated or renewed, 400 for an invalid hash or body, 413 for an
// oversized body, and 503 when the active limit is reached or the registry is closed.
func (a *controlAPI) upsert(w http.ResponseWriter, r *http.Request, hashText string) {
	infoHash, err := parseV1InfoHash(hashText)
	if err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid info hash: %v", err))
		return
	}
	trackers, lease, status, msg := decodeUpsertBody(w, r)
	if msg != "" {
		writeError(w, status, msg)
		return
	}

	_, reg, err := a.registry.Register(infoHash, trackers, lease)
	if err != nil {
		switch {
		case errors.Is(err, errTooManyTorrents):
			writeError(w, http.StatusServiceUnavailable, err.Error())
		case errors.Is(err, errRegistryClosed):
			writeError(w, http.StatusServiceUnavailable, "server is shutting down")
		default:
			log.Printf("control api: register %x: %v", infoHash, err)
			writeError(w, http.StatusInternalServerError, "internal error registering torrent")
		}
		return
	}

	status = http.StatusOK
	if reg.created {
		status = http.StatusCreated
	}
	writeJSON(w, status, upsertResponse{
		InfoHash:       hex.EncodeToString(infoHash[:]),
		Created:        reg.created,
		Trackers:       nonNilTiers(reg.trackers),
		LeaseSeconds:   int64(reg.lease / time.Second),
		LeaseExpiresAt: reg.leaseExpires.UTC(),
	})
}

// decodeUpsertBody reads the request body strictly and returns the tracker list and the lease the
// request asks for. It rejects oversized bodies, malformed JSON, unknown fields, trailing data, a
// missing or null trackers field, a missing, null, zero, negative, or overflowing lease_seconds, and an
// invalid tracker list. On failure it returns a non-empty message and the status to send; nothing has
// been registered yet.
func decodeUpsertBody(w http.ResponseWriter, r *http.Request) ([][]string, time.Duration, int, string) {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxUpsertBodyBytes))
	dec.DisallowUnknownFields()

	var req upsertRequest
	if err := dec.Decode(&req); err != nil {
		status, msg := bodyDecodeError(err)
		return nil, 0, status, msg
	}
	// Anything after the object, other than whitespace, is an error.
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		if err == nil {
			return nil, 0, http.StatusBadRequest, "unexpected data after the JSON object"
		}
		status, msg := bodyDecodeError(err)
		return nil, 0, status, msg
	}
	if req.Trackers == nil {
		return nil, 0, http.StatusBadRequest, `"trackers" is required; send [] to remove every tracker`
	}
	if req.LeaseSeconds == nil {
		return nil, 0, http.StatusBadRequest, `"lease_seconds" is required; send a positive integer number of seconds`
	}
	seconds := *req.LeaseSeconds
	if seconds <= 0 {
		return nil, 0, http.StatusBadRequest, fmt.Sprintf(`"lease_seconds" must be a positive integer, got %d`, seconds)
	}
	if seconds > maxLeaseSeconds {
		return nil, 0, http.StatusBadRequest, fmt.Sprintf(`"lease_seconds" must be at most %d, got %d`, maxLeaseSeconds, seconds)
	}
	if err := validateTrackers(*req.Trackers); err != nil {
		return nil, 0, http.StatusBadRequest, fmt.Sprintf("invalid tracker list: %v", err)
	}
	return *req.Trackers, time.Duration(seconds) * time.Second, 0, ""
}

// bodyDecodeError maps a body read or decode failure to a status and message.
func bodyDecodeError(err error) (int, string) {
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		return http.StatusRequestEntityTooLarge, fmt.Sprintf("request body exceeds %d bytes", maxUpsertBodyBytes)
	}
	if errors.Is(err, io.EOF) {
		return http.StatusBadRequest, "request body is empty"
	}
	var typeErr *json.UnmarshalTypeError
	if errors.As(err, &typeErr) {
		return http.StatusBadRequest, fmt.Sprintf("invalid value for %q: expected %s, got JSON %s", typeErr.Field, typeErr.Type, typeErr.Value)
	}
	return http.StatusBadRequest, fmt.Sprintf("invalid JSON body: %v", err)
}

// isJSONContentType reports whether a Content-Type header names application/json, with or without
// parameters such as charset. A missing header is not accepted.
func isJSONContentType(value string) bool {
	mediaType, _, err := mime.ParseMediaType(value)
	return err == nil && mediaType == "application/json"
}

// sourceAllowed reports whether the remote IP of remoteAddr is in the master allowlist. IPv4-mapped
// IPv6 addresses match IPv4 networks.
func (a *controlAPI) sourceAllowed(remoteAddr string) bool {
	host, _, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		return false
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return false
	}
	for _, network := range a.allowed {
		if network.Contains(ip) {
			return true
		}
	}
	return false
}

// nonNilTiers makes empty tiers encode as [] rather than null, and an empty list encode as [].
func nonNilTiers(tiers [][]string) [][]string {
	out := make([][]string, len(tiers))
	for i, tier := range tiers {
		if tier == nil {
			tier = []string{}
		}
		out[i] = tier
	}
	return out
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		log.Printf("control api: write response: %v", err)
	}
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, errorResponse{Error: msg})
}
