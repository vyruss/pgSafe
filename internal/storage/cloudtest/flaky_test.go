package cloudtest_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/vyruss/pgsafe/internal/storage/cloudtest"
)

// TestFlakyProxyFailsEveryThirdRequestOnce: the proxy fails the first
// attempt of every third distinct request without forwarding it,
// alternately with 503 and a closed connection; a resent request and a
// chunked one reach the server, with the target's path kept.
func TestFlakyProxyFailsEveryThirdRequestOnce(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	var forwarded []string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		forwarded = append(forwarded, r.URL.Path)
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(upstream.Close)
	p := cloudtest.StartFlakyProxy(t, upstream.URL+"/dav", 3)
	if !strings.HasSuffix(p.URL, "/dav") {
		t.Fatalf("proxy URL %q does not keep the target's path /dav", p.URL)
	}
	put := func(path string, body io.Reader) string {
		t.Helper()
		req, err := http.NewRequest(http.MethodPut, p.URL+path, body)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return "error"
		}
		_ = resp.Body.Close()
		return resp.Status[:3]
	}
	got := make([]string, 0, 12)
	for _, path := range []string{"/a", "/b", "/c", "/c", "/d", "/e", "/f", "/f", "/g", "/h"} {
		got = append(got, put(path, strings.NewReader("x")))
	}
	got = append(got, put("/chunked", io.NopCloser(strings.NewReader("x"))), put("/i", strings.NewReader("x")))
	want := []string{"204", "204", "503", "204", "204", "204", "error", "204", "204", "204", "204", "503"}
	if !slices.Equal(got, want) {
		t.Errorf("statuses = %v, want %v", got, want)
	}
	if n := p.Faults(); n != 3 {
		t.Errorf("Faults = %d, want 3", n)
	}
	mu.Lock()
	defer mu.Unlock()
	wantForwarded := []string{"/dav/a", "/dav/b", "/dav/c", "/dav/d", "/dav/e", "/dav/f", "/dav/g", "/dav/h", "/dav/chunked"}
	if !slices.Equal(forwarded, wantForwarded) {
		t.Errorf("forwarded %v, want %v", forwarded, wantForwarded)
	}
}
