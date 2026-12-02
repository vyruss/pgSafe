package cloudtest

import (
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"sync"
	"testing"
)

// FlakyProxy is a reverse proxy that fails the first attempt of every
// period-th distinct request (method and path), alternately with 503
// Service Unavailable and by closing the connection without a response. A
// failed request never reaches the server, so a client that sends it again
// gets the same result as without the proxy. Chunked requests, whose
// streamed body a client cannot send again, always pass and are not
// counted.
type FlakyProxy struct {
	URL string // the target URL, with the proxy's scheme and host

	period int
	mu     sync.Mutex
	seen   map[string]bool
	faults int
}

// reset is the fault that closes the client's connection.
const reset = -1

// StartFlakyProxy starts a FlakyProxy that fails every period-th distinct
// request to target, an http URL whose path FlakyProxy.URL keeps, and stops
// it when the test ends. The Host header goes to the server unchanged, so
// WebDAV Destination headers built from FlakyProxy.URL match it.
func StartFlakyProxy(t *testing.T, target string, period int) *FlakyProxy {
	t.Helper()
	u, err := url.Parse(target)
	if err != nil {
		t.Fatalf("StartFlakyProxy: %v", err)
	}
	upstream := &url.URL{Scheme: u.Scheme, Host: u.Host}
	rp := &httputil.ReverseProxy{Rewrite: func(r *httputil.ProxyRequest) {
		r.SetURL(upstream)
		r.Out.Host = r.In.Host
	}}
	p := &FlakyProxy{period: period, seen: map[string]bool{}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch p.fault(r) {
		case http.StatusServiceUnavailable:
			w.WriteHeader(http.StatusServiceUnavailable)
		case reset:
			if conn, _, err := w.(http.Hijacker).Hijack(); err == nil {
				_ = conn.Close()
			}
		default:
			rp.ServeHTTP(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	p.URL = srv.URL + u.Path
	return p
}

// Faults returns how many requests the proxy has failed.
func (p *FlakyProxy) Faults() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.faults
}

// fault returns the fault for r: 0 to forward it, 503 or reset.
func (p *FlakyProxy) fault(r *http.Request) int {
	if r.ContentLength < 0 {
		return 0
	}
	key := r.Method + " " + r.URL.Path
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.seen[key] {
		return 0
	}
	p.seen[key] = true
	if len(p.seen)%p.period != 0 {
		return 0
	}
	p.faults++
	if p.faults%2 == 1 {
		return http.StatusServiceUnavailable
	}
	return reset
}
