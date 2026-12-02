package webdav_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vyruss/pgsafe/internal/storage/webdav"
)

// reply is what the stub server answers to one "METHOD /path" request.
type reply struct {
	status int
	body   string
}

// request is what the stub server received.
type request struct {
	method, path, user, pass string
	header                   http.Header
	length                   int64 // Content-Length; -1 for a chunked body
	body                     string
}

// reset, in stub.fails, closes the connection without a response.
const reset = -1

// stub is a WebDAV server that answers from a fixed table and records
// every request; a request not in the table gets 500. Before answering
// from the table, it fails a request with each status queued for it in
// fails, in order.
type stub struct {
	mu       sync.Mutex
	replies  map[string]reply
	fails    map[string][]int
	requests []request
}

func newStub(t *testing.T, replies map[string]reply) (*stub, *httptest.Server) {
	t.Helper()
	s := &stub{replies: replies, fails: map[string][]int{}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		user, pass, _ := r.BasicAuth()
		key := r.Method + " " + r.URL.EscapedPath()
		s.mu.Lock()
		s.requests = append(s.requests, request{r.Method, r.URL.EscapedPath(), user, pass, r.Header.Clone(), r.ContentLength, string(body)})
		fail := 0
		if f := s.fails[key]; len(f) > 0 {
			fail, s.fails[key] = f[0], f[1:]
		}
		rep, ok := s.replies[key]
		s.mu.Unlock()
		if fail == reset {
			if conn, _, err := w.(http.Hijacker).Hijack(); err == nil {
				_ = conn.Close()
			}
			return
		}
		if fail != 0 {
			w.WriteHeader(fail)
			return
		}
		if !ok {
			rep = reply{status: http.StatusInternalServerError}
		}
		if strings.HasPrefix(rep.body, "<?xml") {
			w.Header().Set("Content-Type", "application/xml; charset=utf-8")
		}
		w.WriteHeader(rep.status)
		_, _ = io.WriteString(w, rep.body)
	}))
	t.Cleanup(srv.Close)
	return s, srv
}

func (s *stub) seen() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, 0, len(s.requests))
	for _, r := range s.requests {
		out = append(out, r.method+" "+r.path)
	}
	return out
}

// count returns how many times the stub received "METHOD /path".
func (s *stub) count(key string) int {
	n := 0
	for _, r := range s.seen() {
		if r == key {
			n++
		}
	}
	return n
}

func (s *stub) last(method string) request {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := len(s.requests) - 1; i >= 0; i-- {
		if s.requests[i].method == method {
			return s.requests[i]
		}
	}
	return request{}
}

func newBackend(t *testing.T, srv *httptest.Server) *webdav.Backend {
	t.Helper()
	b, err := webdav.New(webdav.Options{URL: srv.URL + "/dav", Username: "pgsafe", Password: "secret"})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return b
}

func TestNewRejectsUnusableURLs(t *testing.T) {
	t.Parallel()
	for _, u := range []string{"", "storagebox.example/dav", "ftp://storagebox.example/dav", "https:///dav"} {
		if _, err := webdav.New(webdav.Options{URL: u, Username: "u", Password: "p"}); err == nil {
			t.Errorf("New(%q): want error", u)
		}
	}
}

// TestPutUploadsToATempNameThenMovesIt: Put creates the missing parent
// collections, streams the body to <path>.pgsafe-tmp, and on Close moves it
// over <path>, so a failed upload never leaves a partial file under the
// final name. Every request carries the credentials.
func TestPutUploadsToATempNameThenMovesIt(t *testing.T) {
	t.Parallel()
	s, srv := newStub(t, map[string]reply{
		"MKCOL /dav/":                      {status: http.StatusMethodNotAllowed},
		"MKCOL /dav/b%20c/":                {status: http.StatusCreated},
		"PUT /dav/b%20c/f%23g.pgsafe-tmp":  {status: http.StatusCreated},
		"MOVE /dav/b%20c/f%23g.pgsafe-tmp": {status: http.StatusNoContent},
	})
	b := newBackend(t, srv)
	w, err := b.Put(context.Background(), "b c/f#g")
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if _, err := io.WriteString(w, "payload"); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	want := []string{"MKCOL /dav/", "MKCOL /dav/b%20c/", "PUT /dav/b%20c/f%23g.pgsafe-tmp", "MOVE /dav/b%20c/f%23g.pgsafe-tmp"}
	if got := s.seen(); !slices.Equal(got, want) {
		t.Errorf("requests = %v, want %v", got, want)
	}
	if put := s.last(http.MethodPut); put.body != "payload" || put.user != "pgsafe" || put.pass != "secret" {
		t.Errorf("PUT body %q as %q/%q, want payload as pgsafe/secret", put.body, put.user, put.pass)
	}
	move := s.last("MOVE")
	if got := move.header.Get("Destination"); got != srv.URL+"/dav/b%20c/f%23g" {
		t.Errorf("MOVE Destination = %q", got)
	}
	if got := move.header.Get("Overwrite"); got != "T" {
		t.Errorf("Put's MOVE Overwrite = %q, want T", got)
	}
}

// TestCommitRefusesToOverwrite: Commit moves tmp to final with Overwrite: F,
// and the server's 412 Precondition Failed comes back as os.ErrExist.
func TestCommitRefusesToOverwrite(t *testing.T) {
	t.Parallel()
	s, srv := newStub(t, map[string]reply{
		"MKCOL /dav/":              {status: http.StatusMethodNotAllowed},
		"MKCOL /dav/b/":            {status: http.StatusMethodNotAllowed},
		"MOVE /dav/b/manifest.tmp": {status: http.StatusPreconditionFailed},
	})
	b := newBackend(t, srv)
	err := b.Commit(context.Background(), "b/manifest.tmp", "b/manifest")
	if !errors.Is(err, os.ErrExist) {
		t.Fatalf("Commit onto an existing file = %v, want os.ErrExist", err)
	}
	move := s.last("MOVE")
	if got := move.header.Get("Overwrite"); got != "F" {
		t.Errorf("Commit's MOVE Overwrite = %q, want F", got)
	}
	if got := move.header.Get("Destination"); got != srv.URL+"/dav/b/manifest" {
		t.Errorf("MOVE Destination = %q", got)
	}
}

func TestMissingFilesReturnErrNotExist(t *testing.T) {
	t.Parallel()
	_, srv := newStub(t, map[string]reply{
		"GET /dav/nope":      {status: http.StatusNotFound},
		"DELETE /dav/nope":   {status: http.StatusNotFound},
		"PROPFIND /dav/nope": {status: http.StatusNotFound},
		"MOVE /dav/nope":     {status: http.StatusNotFound},
		"MKCOL /dav/":        {status: http.StatusMethodNotAllowed},
	})
	b := newBackend(t, srv)
	ctx := context.Background()
	if _, err := b.Get(ctx, "nope"); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("Get = %v, want os.ErrNotExist", err)
	}
	if err := b.Delete(ctx, "nope"); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("Delete = %v, want os.ErrNotExist", err)
	}
	if _, err := b.Stat(ctx, "nope"); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("Stat = %v, want os.ErrNotExist", err)
	}
	if err := b.Commit(ctx, "nope", "final"); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("Commit of a missing tmp = %v, want os.ErrNotExist", err)
	}
}

const rootListing = `<?xml version="1.0" encoding="utf-8"?>
<D:multistatus xmlns:D="DAV:" xmlns:lp1="DAV:">
<D:response><D:href>/dav/</D:href><D:propstat><D:prop><lp1:resourcetype><D:collection/></lp1:resourcetype></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>
<D:response><D:href>/dav/top%20file</D:href><D:propstat><D:prop><lp1:resourcetype/><lp1:getcontentlength>7</lp1:getcontentlength><lp1:getlastmodified>Tue, 01 Dec 2026 13:15:42 GMT</lp1:getlastmodified></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>
<D:response><D:href>/dav/top%20file.pgsafe-tmp</D:href><D:propstat><D:prop><lp1:resourcetype/><lp1:getcontentlength>3</lp1:getcontentlength></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>
<D:response><D:href>/dav/sub/</D:href><D:propstat><D:prop><lp1:resourcetype><D:collection/></lp1:resourcetype></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat><D:propstat><D:prop><lp1:getcontentlength/></D:prop><D:status>HTTP/1.1 404 Not Found</D:status></D:propstat></D:response>
</D:multistatus>`

// subListing gives its hrefs as full URLs, which RFC 4918 allows.
const subListing = `<?xml version="1.0" encoding="utf-8"?>
<multistatus xmlns="DAV:">
<response><href>http://storagebox.example/dav/sub/</href><propstat><prop><resourcetype><collection/></resourcetype></prop><status>HTTP/1.1 200 OK</status></propstat></response>
<response><href>http://storagebox.example/dav/sub/deep%23file</href><propstat><prop><resourcetype/><getcontentlength>42</getcontentlength><getlastmodified>Mon, 30 Nov 2026 08:00:00 GMT</getlastmodified></prop><status>HTTP/1.1 200 OK</status></propstat></response>
</multistatus>`

// TestListWalksCollectionsOneLevelAtATime: List never asks for Depth:
// infinity, which servers commonly refuse; it walks every collection with
// Depth: 1, returns the files under it with their storage-relative paths
// decoded, and leaves out collections and in-flight .pgsafe-tmp uploads.
func TestListWalksCollectionsOneLevelAtATime(t *testing.T) {
	t.Parallel()
	s, srv := newStub(t, map[string]reply{
		"PROPFIND /dav/":     {status: http.StatusMultiStatus, body: rootListing},
		"PROPFIND /dav/sub/": {status: http.StatusMultiStatus, body: subListing},
	})
	b := newBackend(t, srv)
	files, err := b.List(context.Background(), "")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	got := make([]string, 0, len(files))
	for _, f := range files {
		got = append(got, f.Path)
	}
	slices.Sort(got)
	if want := []string{"sub/deep#file", "top file"}; !slices.Equal(got, want) {
		t.Fatalf("List = %v, want %v", got, want)
	}
	for _, f := range files {
		if f.Path == "sub/deep#file" && (f.Size != 42 || !f.ModTime.Equal(time.Date(2026, 11, 30, 8, 0, 0, 0, time.UTC))) {
			t.Errorf("sub/deep#file = %+v, want size 42 at 2026-11-30 08:00 UTC", f)
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range s.requests {
		if d := r.header.Get("Depth"); d != "1" {
			t.Errorf("%s %s sent Depth %q, want 1", r.method, r.path, d)
		}
	}
}

func TestListOfAMissingCollectionIsEmpty(t *testing.T) {
	t.Parallel()
	_, srv := newStub(t, map[string]reply{"PROPFIND /dav/wal/": {status: http.StatusNotFound}})
	files, err := newBackend(t, srv).List(context.Background(), "wal")
	if err != nil || len(files) != 0 {
		t.Errorf("List of a missing collection = %v, %v; want empty, nil", files, err)
	}
}

// TestConcurrentPutsCreateEachCollectionOnce: parallel backup workers
// writing into the same new collection send one MKCOL for it, not one each.
// A Hetzner Storage Box answers 403 Forbidden to some of several
// simultaneous MKCOLs of the same new collection.
func TestConcurrentPutsCreateEachCollectionOnce(t *testing.T) {
	t.Parallel()
	replies := map[string]reply{
		"MKCOL /dav/":     {status: http.StatusMethodNotAllowed},
		"MKCOL /dav/dir/": {status: http.StatusCreated},
	}
	for i := 0; i < 8; i++ {
		f := "/dav/dir/f" + string(rune('0'+i))
		replies["PUT "+f+".pgsafe-tmp"] = reply{status: http.StatusCreated}
		replies["MOVE "+f+".pgsafe-tmp"] = reply{status: http.StatusCreated}
	}
	s, srv := newStub(t, replies)
	b := newBackend(t, srv)
	var wg sync.WaitGroup
	errs := make([]error, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			w, err := b.Put(context.Background(), "dir/f"+string(rune('0'+i)))
			if err == nil {
				err = w.Close()
			}
			errs[i] = err
		}(i)
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Errorf("Put %d: %v", i, err)
		}
	}
	if n := s.count("MKCOL /dav/dir/"); n != 1 {
		t.Errorf("MKCOL /dav/dir/ sent %d times, want 1", n)
	}
}

func store(ctx context.Context, b *webdav.Backend, rel string, body []byte) error {
	w, err := b.Put(ctx, rel)
	if err != nil {
		return err
	}
	if _, err := w.Write(body); err != nil {
		_ = w.Close()
		return err
	}
	return w.Close()
}

const fileListing = `<?xml version="1.0" encoding="utf-8"?>
<D:multistatus xmlns:D="DAV:">
<D:response><D:href>/dav/f</D:href><D:propstat><D:prop><D:resourcetype/><D:getcontentlength>7</D:getcontentlength></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>
</D:multistatus>`

// TestTransientFailuresAreRetried: after a network error or a 408, 429,
// 500, 502, 503 or 504, every operation sends its request again and
// succeeds when the server does, and a resent upload carries the whole
// body.
func TestTransientFailuresAreRetried(t *testing.T) {
	t.Parallel()
	s, srv := newStub(t, map[string]reply{
		"MKCOL /dav/":            {status: http.StatusMethodNotAllowed},
		"PUT /dav/f.pgsafe-tmp":  {status: http.StatusCreated},
		"MOVE /dav/f.pgsafe-tmp": {status: http.StatusNoContent},
		"GET /dav/f":             {status: http.StatusOK, body: "payload"},
		"PROPFIND /dav/f":        {status: http.StatusMultiStatus, body: fileListing},
		"PROPFIND /dav/":         {status: http.StatusMultiStatus, body: rootListing},
		"PROPFIND /dav/sub/":     {status: http.StatusMultiStatus, body: subListing},
		"MOVE /dav/t":            {status: http.StatusCreated},
		"DELETE /dav/f":          {status: http.StatusNoContent},
	})
	fails := map[string][]int{
		"MKCOL /dav/":            {http.StatusGatewayTimeout},
		"PUT /dav/f.pgsafe-tmp":  {http.StatusServiceUnavailable, reset},
		"MOVE /dav/f.pgsafe-tmp": {reset},
		"GET /dav/f":             {http.StatusBadGateway},
		"PROPFIND /dav/f":        {http.StatusTooManyRequests},
		"PROPFIND /dav/":         {http.StatusServiceUnavailable},
		"MOVE /dav/t":            {http.StatusRequestTimeout},
		"DELETE /dav/f":          {http.StatusInternalServerError},
	}
	for k, v := range fails {
		s.fails[k] = slices.Clone(v)
	}
	b := newBackend(t, srv)
	webdav.SetTimings(b, time.Minute, time.Millisecond)
	ctx := context.Background()

	if err := store(ctx, b, "f", []byte("payload")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	rc, err := b.Get(ctx, "f")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got, err := io.ReadAll(rc); err != nil || string(got) != "payload" {
		t.Errorf("Get = %q, %v; want payload", got, err)
	}
	_ = rc.Close()
	if fi, err := b.Stat(ctx, "f"); err != nil || fi.Size != 7 {
		t.Errorf("Stat = %+v, %v; want 7 bytes", fi, err)
	}
	if files, err := b.List(ctx, ""); err != nil || len(files) != 2 {
		t.Errorf("List = %v, %v; want 2 files", files, err)
	}
	if err := b.Commit(ctx, "t", "c"); err != nil {
		t.Errorf("Commit: %v", err)
	}
	if err := b.Delete(ctx, "f"); err != nil {
		t.Errorf("Delete: %v", err)
	}

	for key, f := range fails {
		if got, want := s.count(key), len(f)+1; got != want {
			t.Errorf("%s sent %d times, want %d", key, got, want)
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range s.requests {
		if r.method == http.MethodPut && (r.body != "payload" || r.length != 7) {
			t.Errorf("a PUT sent %q with Content-Length %d, want payload with 7", r.body, r.length)
		}
	}
}

// TestRetriesStopAtTheLastAttempt: a request that keeps failing is sent
// Attempts times, and the last failure comes back to the caller.
func TestRetriesStopAtTheLastAttempt(t *testing.T) {
	t.Parallel()
	s, srv := newStub(t, map[string]reply{
		"MKCOL /dav/":              {status: http.StatusMethodNotAllowed},
		"PUT /dav/f.pgsafe-tmp":    {status: http.StatusServiceUnavailable},
		"DELETE /dav/f.pgsafe-tmp": {status: http.StatusNotFound},
	})
	b := newBackend(t, srv)
	webdav.SetTimings(b, time.Minute, time.Millisecond)
	err := store(context.Background(), b, "f", []byte("payload"))
	if err == nil || !strings.Contains(err.Error(), "503") {
		t.Errorf("Put against a server that keeps answering 503 = %v, want the 503", err)
	}
	if n := s.count("PUT /dav/f.pgsafe-tmp"); n != webdav.Attempts {
		t.Errorf("PUT sent %d times, want %d", n, webdav.Attempts)
	}
}

// TestPermanentFailuresAreNotRetried: statuses that another attempt
// cannot change go back to the caller after one request.
func TestPermanentFailuresAreNotRetried(t *testing.T) {
	t.Parallel()
	s, srv := newStub(t, map[string]reply{
		"MKCOL /dav/":              {status: http.StatusMethodNotAllowed},
		"GET /dav/a":               {status: http.StatusUnauthorized},
		"GET /dav/b":               {status: http.StatusForbidden},
		"PROPFIND /dav/c":          {status: http.StatusNotFound},
		"PUT /dav/d.pgsafe-tmp":    {status: http.StatusConflict},
		"DELETE /dav/d.pgsafe-tmp": {status: http.StatusNotFound},
	})
	b := newBackend(t, srv)
	webdav.SetTimings(b, time.Minute, time.Millisecond)
	ctx := context.Background()
	if _, err := b.Get(ctx, "a"); err == nil {
		t.Error("Get after 401: want an error")
	}
	if _, err := b.Get(ctx, "b"); err == nil {
		t.Error("Get after 403: want an error")
	}
	if _, err := b.Stat(ctx, "c"); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("Stat after 404 = %v, want os.ErrNotExist", err)
	}
	if err := store(ctx, b, "d", []byte("x")); err == nil {
		t.Error("Put after 409: want an error")
	}
	for _, key := range []string{"GET /dav/a", "GET /dav/b", "PROPFIND /dav/c", "PUT /dav/d.pgsafe-tmp"} {
		if n := s.count(key); n != 1 {
			t.Errorf("%s sent %d times, want 1", key, n)
		}
	}
}

// TestRetryWaitEndsWithTheContext: a caller that gives up does not wait
// out the backoff.
func TestRetryWaitEndsWithTheContext(t *testing.T) {
	t.Parallel()
	_, srv := newStub(t, map[string]reply{"GET /dav/f": {status: http.StatusServiceUnavailable}})
	b := newBackend(t, srv)
	webdav.SetTimings(b, time.Minute, time.Hour)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	if _, err := b.Get(ctx, "f"); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Get = %v, want context.DeadlineExceeded", err)
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Errorf("Get returned after %s, want soon after the context ended", d)
	}
}

// TestLargeUploadsStreamAndAreSentOnce: an upload up to RetryLimit goes in
// one PUT with a Content-Length; a larger one streams in a chunked PUT
// instead of being held in memory, so its failure is returned, not resent.
func TestLargeUploadsStreamAndAreSentOnce(t *testing.T) {
	t.Parallel()
	s, srv := newStub(t, map[string]reply{
		"MKCOL /dav/":                {status: http.StatusMethodNotAllowed},
		"PUT /dav/big.pgsafe-tmp":    {status: http.StatusCreated},
		"MOVE /dav/big.pgsafe-tmp":   {status: http.StatusNoContent},
		"DELETE /dav/big.pgsafe-tmp": {status: http.StatusNotFound},
	})
	b := newBackend(t, srv)
	webdav.SetTimings(b, time.Minute, time.Millisecond)
	ctx := context.Background()
	big := make([]byte, webdav.RetryLimit+1)
	if err := store(ctx, b, "big", big); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if put := s.last(http.MethodPut); put.length != -1 || len(put.body) != len(big) {
		t.Errorf("PUT of %d bytes had Content-Length %d and sent %d bytes, want chunked with all of them", len(big), put.length, len(put.body))
	}
	s.mu.Lock()
	s.fails["PUT /dav/big.pgsafe-tmp"] = []int{http.StatusServiceUnavailable}
	s.mu.Unlock()
	if err := store(ctx, b, "big", big); err == nil || !strings.Contains(err.Error(), "503") {
		t.Errorf("streamed Put after 503 = %v, want the 503", err)
	}
	if n := s.count("PUT /dav/big.pgsafe-tmp"); n != 2 {
		t.Errorf("PUT sent %d times for two Puts, want 2", n)
	}
}

// TestStalledConnectionsTimeOut: a server that stops answering, or stops
// reading an upload, fails the request after the stall timeout instead of
// hanging, and the request is retried.
func TestStalledConnectionsTimeOut(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	var mu sync.Mutex
	gets := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case "MKCOL":
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		case http.MethodGet:
			mu.Lock()
			gets++
			mu.Unlock()
		}
		<-release
	}))
	t.Cleanup(func() { close(release); srv.Close() })
	b := newBackend(t, srv)
	webdav.SetTimings(b, 200*time.Millisecond, time.Millisecond)
	ctx := context.Background()
	start := time.Now()
	if _, err := b.Get(ctx, "f"); err == nil {
		t.Error("Get from a server that never answers: want an error")
	}
	mu.Lock()
	if gets != webdav.Attempts {
		t.Errorf("GET sent %d times, want %d", gets, webdav.Attempts)
	}
	mu.Unlock()

	w, err := b.Put(ctx, "big")
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	chunk := make([]byte, 1<<20)
	var werr error
	for i := 0; i < webdav.RetryLimit>>20+64 && werr == nil; i++ {
		_, werr = w.Write(chunk)
	}
	if cerr := w.Close(); werr == nil && cerr == nil {
		t.Error("upload to a server that stops reading: want an error from Write or Close")
	}
	if d := time.Since(start); d > 30*time.Second {
		t.Errorf("stalled requests took %s to fail, want about the stall timeout per attempt", d)
	}
}

// TestSlowTransfersAreNotCutOff: the stall timeout bounds the time without
// progress, not the length of a transfer.
func TestSlowTransfersAreNotCutOff(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		for i := 0; i < 10; i++ {
			_, _ = io.WriteString(w, "x")
			w.(http.Flusher).Flush()
			time.Sleep(100 * time.Millisecond)
		}
	}))
	t.Cleanup(srv.Close)
	b := newBackend(t, srv)
	webdav.SetTimings(b, 500*time.Millisecond, time.Millisecond)
	start := time.Now()
	rc, err := b.Get(context.Background(), "f")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	defer func() { _ = rc.Close() }()
	if got, err := io.ReadAll(rc); err != nil || string(got) != "xxxxxxxxxx" {
		t.Errorf("slow Get = %q, %v; want 10 bytes", got, err)
	}
	if d := time.Since(start); d < 500*time.Millisecond {
		t.Errorf("transfer took %s, want longer than the 500ms stall timeout for this test to mean anything", d)
	}
}
