//go:build integration_cloud

package webdav_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"filippo.io/age"
	"github.com/vyruss/pgsafe/internal/filter"
	"github.com/vyruss/pgsafe/internal/storage/cloudtest"
	"github.com/vyruss/pgsafe/internal/storage/webdav"
	"github.com/vyruss/pgsafe/internal/wal/archive"
)

// suite is every behaviour pgSafe needs from a WebDAV server. It runs
// against the httpd emulator and, when configured, a real server. Each
// test gets a fresh Backend on its own collection, which Open creates.
var suite = map[string]func(t *testing.T, r *webdav.Backend){
	"PutRoundTrip":              putRoundTrip,
	"PutReplacesAnExistingFile": putReplacesAnExistingFile,
	"Stat":                      stat,
	"MissingFiles":              missingFiles,
	"List":                      list,
	"CommitMovesTmpToFinal":     commitMovesTmpToFinal,
	"CommitRefusesOverwrite":    commitRefusesOverwrite,
	"ArchivesWAL":               archivesWAL,
	"ConcurrentPutsIntoANewDir": concurrentPutsIntoANewDir,
}

func runSuite(t *testing.T, url, username, password string) {
	t.Helper()
	for name, test := range suite {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			b, err := webdav.New(webdav.Options{URL: url + "/" + name, Username: username, Password: password})
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			for i := 0; i < 2; i++ {
				if err := b.Open(context.Background()); err != nil {
					t.Fatalf("Open %d: %v", i+1, err)
				}
			}
			test(t, b)
		})
	}
}

func TestWebDAVEmulator(t *testing.T) {
	ep := cloudtest.StartWebDAV(t)
	runSuite(t, ep.URL, ep.Username, ep.Password)
}

// TestWebDAVEmulatorThroughAFlakyProxy runs the suite through a proxy that
// fails every third distinct request with 503 or a closed connection before
// it reaches the server; retries must hide every failure.
func TestWebDAVEmulatorThroughAFlakyProxy(t *testing.T) {
	ep := cloudtest.StartWebDAV(t)
	p := cloudtest.StartFlakyProxy(t, ep.URL, 3)
	t.Cleanup(func() {
		if p.Faults() == 0 {
			t.Error("the proxy failed no requests, so the suite did not exercise retries")
		}
	})
	runSuite(t, p.URL, ep.Username, ep.Password)
}

// TestWebDAVRealServer runs the suite against a real server, such as a
// Hetzner Storage Box sub-account, in a per-run collection under
// PGSAFE_REAL_WEBDAV_URL that it deletes afterwards. Gated like the other
// real-cloud tests (internal/storage/cloudtest).
func TestWebDAVRealServer(t *testing.T) {
	if os.Getenv("PGSAFE_REAL_CLOUD") != "1" {
		t.Skip("set PGSAFE_REAL_CLOUD=1 + PGSAFE_REAL_WEBDAV_{URL,USERNAME,PASSWORD} to run")
	}
	url, user, pass := os.Getenv("PGSAFE_REAL_WEBDAV_URL"), os.Getenv("PGSAFE_REAL_WEBDAV_USERNAME"), os.Getenv("PGSAFE_REAL_WEBDAV_PASSWORD")
	if url == "" || user == "" || pass == "" {
		t.Skip("PGSAFE_REAL_WEBDAV_{URL,USERNAME,PASSWORD} required")
	}
	run := url + "/pgsafe-test-" + time.Now().UTC().Format("20060102T150405")
	t.Cleanup(func() {
		req, err := http.NewRequest(http.MethodDelete, run+"/", nil)
		if err != nil {
			t.Errorf("cleanup: %v", err)
			return
		}
		req.SetBasicAuth(user, pass)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Errorf("cleanup DELETE %s: %v", run, err)
			return
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusOK {
			t.Errorf("cleanup DELETE %s: %s", run, resp.Status)
		}
	})
	root, err := webdav.New(webdav.Options{URL: run, Username: user, Password: pass})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := root.Open(context.Background()); err != nil {
		t.Fatalf("Open %s: %v", run, err)
	}
	runSuite(t, run, user, pass)
}

func putBytes(t *testing.T, r *webdav.Backend, rel string, body []byte) {
	t.Helper()
	w, err := r.Put(context.Background(), rel)
	if err != nil {
		t.Fatalf("Put %s: %v", rel, err)
	}
	if _, err := w.Write(body); err != nil {
		t.Fatalf("Write %s: %v", rel, err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close %s: %v", rel, err)
	}
}

func getBytes(t *testing.T, r *webdav.Backend, rel string) []byte {
	t.Helper()
	rc, err := r.Get(context.Background(), rel)
	if err != nil {
		t.Fatalf("Get %s: %v", rel, err)
	}
	defer func() { _ = rc.Close() }()
	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("read %s: %v", rel, err)
	}
	return got
}

// putRoundTrip uploads, into collections that do not exist yet, 20 MiB in
// one PUT with a Content-Length and RetryLimit+8 MiB in a chunked PUT, and
// reads the same bytes back.
func putRoundTrip(t *testing.T, r *webdav.Backend) {
	for _, size := range []int{20 << 20, webdav.RetryLimit + 8<<20} {
		body := make([]byte, size)
		if _, err := rand.Read(body); err != nil {
			t.Fatal(err)
		}
		rel := fmt.Sprintf("20261201T000000F/base/16384/%d", size)
		putBytes(t, r, rel, body)
		if got := getBytes(t, r, rel); !bytes.Equal(got, body) {
			t.Errorf("round trip returned %d bytes, want the %d written", len(got), len(body))
		}
	}
}

func putReplacesAnExistingFile(t *testing.T, r *webdav.Backend) {
	putBytes(t, r, "Storage-Metadata.json", []byte("first"))
	putBytes(t, r, "Storage-Metadata.json", []byte("second"))
	if got := getBytes(t, r, "Storage-Metadata.json"); string(got) != "second" {
		t.Errorf("after two Puts = %q, want second", got)
	}
}

func stat(t *testing.T, r *webdav.Backend) {
	putBytes(t, r, "dir/file", []byte("12345"))
	fi, err := r.Stat(context.Background(), "dir/file")
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	if fi.Path != "dir/file" || fi.Size != 5 || fi.ModTime.IsZero() {
		t.Errorf("Stat = %+v, want dir/file, 5 bytes, a modification time", fi)
	}
}

func missingFiles(t *testing.T, r *webdav.Backend) {
	ctx := context.Background()
	if _, err := r.Get(ctx, "nope"); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("Get = %v, want os.ErrNotExist", err)
	}
	if _, err := r.Stat(ctx, "nope"); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("Stat = %v, want os.ErrNotExist", err)
	}
	if err := r.Delete(ctx, "nope"); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("Delete = %v, want os.ErrNotExist", err)
	}
}

// list walks nested collections without PROPFIND Depth: infinity, which
// the emulator, like many servers, refuses.
func list(t *testing.T, r *webdav.Backend) {
	for _, rel := range []string{"a", "sub/b", "sub/c", "deep/sub/d"} {
		putBytes(t, r, rel, []byte(rel))
	}
	list := func(prefix string) []string {
		t.Helper()
		files, err := r.List(context.Background(), prefix)
		if err != nil {
			t.Fatalf("List(%q): %v", prefix, err)
		}
		out := make([]string, 0, len(files))
		for _, f := range files {
			out = append(out, f.Path)
		}
		slices.Sort(out)
		return out
	}
	if got, want := list(""), []string{"a", "deep/sub/d", "sub/b", "sub/c"}; !slices.Equal(got, want) {
		t.Errorf("List(\"\") = %v, want %v", got, want)
	}
	if got, want := list("sub"), []string{"sub/b", "sub/c"}; !slices.Equal(got, want) {
		t.Errorf("List(sub) = %v, want %v", got, want)
	}
	if got := list("wal"); len(got) != 0 {
		t.Errorf("List(wal) of a missing collection = %v, want empty", got)
	}
}

func commitMovesTmpToFinal(t *testing.T, r *webdav.Backend) {
	putBytes(t, r, "b/backup_manifest.tmp", []byte("manifest"))
	if err := r.Commit(context.Background(), "b/backup_manifest.tmp", "b/backup_manifest"); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if got := getBytes(t, r, "b/backup_manifest"); string(got) != "manifest" {
		t.Errorf("final = %q", got)
	}
	if _, err := r.Stat(context.Background(), "b/backup_manifest.tmp"); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("tmp after Commit: %v, want os.ErrNotExist", err)
	}
}

func commitRefusesOverwrite(t *testing.T, r *webdav.Backend) {
	putBytes(t, r, "b/backup_manifest", []byte("committed"))
	putBytes(t, r, "b/backup_manifest.tmp", []byte("late"))
	if err := r.Commit(context.Background(), "b/backup_manifest.tmp", "b/backup_manifest"); !errors.Is(err, os.ErrExist) {
		t.Fatalf("Commit onto an existing file = %v, want os.ErrExist", err)
	}
	if got := getBytes(t, r, "b/backup_manifest"); string(got) != "committed" {
		t.Errorf("final after a refused Commit = %q, want committed", got)
	}
}

// archivesWAL runs the WAL archive through WebDAV: archive.Push
// stores a segment compressed and encrypted, a retry is a no-op, and
// archive.Get finds it by name and writes back the same bytes.
func archivesWAL(t *testing.T, r *webdav.Backend) {
	id, err := age.GenerateX25519Identity()
	if err != nil {
		t.Fatal(err)
	}
	opts := filter.Options{Codec: "zstd", Recipients: []age.Recipient{id.Recipient()}}
	const seg = "000000010000000000000005"
	body := bytes.Repeat([]byte("WAL record "), 10000)
	src := filepath.Join(t.TempDir(), seg)
	if err := os.WriteFile(src, body, 0o600); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for i := 0; i < 2; i++ {
		if err := archive.Push(ctx, r, 1, src, opts); err != nil {
			t.Fatalf("Push %d: %v", i+1, err)
		}
	}
	dst := filepath.Join(t.TempDir(), seg)
	if err := archive.Get(ctx, r, 1, seg, dst, []age.Identity{id}); err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got, err := os.ReadFile(dst); err != nil || !bytes.Equal(got, body) {
		t.Errorf("Get wrote %d bytes (%v), want the %d pushed", len(got), err, len(body))
	}
}

// concurrentPutsIntoANewDir writes 16 files into the same new collections
// at once, as parallel backup workers do. A Hetzner Storage Box refuses
// some of several simultaneous MKCOLs of one new collection with 403
// Forbidden, so the Backend must create each collection once.
func concurrentPutsIntoANewDir(t *testing.T, r *webdav.Backend) {
	const n = 16
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			w, err := r.Put(context.Background(), fmt.Sprintf("backup/pg_xact/%04X", i))
			if err == nil {
				_, err = fmt.Fprintf(w, "file %d", i)
			}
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
	files, err := r.List(context.Background(), "backup")
	if err != nil || len(files) != n {
		t.Errorf("List(backup) = %d files, %v; want %d", len(files), err, n)
	}
}
