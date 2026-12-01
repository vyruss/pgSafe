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
	body                     string
}

// stub is a WebDAV server that answers from a fixed table and records
// every request; a request not in the table gets 500.
type stub struct {
	mu       sync.Mutex
	replies  map[string]reply
	requests []request
}

func newStub(t *testing.T, replies map[string]reply) (*stub, *httptest.Server) {
	t.Helper()
	s := &stub{replies: replies}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		user, pass, _ := r.BasicAuth()
		s.mu.Lock()
		s.requests = append(s.requests, request{r.Method, r.URL.EscapedPath(), user, pass, r.Header.Clone(), string(body)})
		rep, ok := s.replies[r.Method+" "+r.URL.EscapedPath()]
		s.mu.Unlock()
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
	n := 0
	for _, r := range s.seen() {
		if r == "MKCOL /dav/dir/" {
			n++
		}
	}
	if n != 1 {
		t.Errorf("MKCOL /dav/dir/ sent %d times, want 1", n)
	}
}
