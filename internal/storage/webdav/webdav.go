// Package webdav implements storage.Backend against an RFC 4918 WebDAV
// server, such as a Hetzner Storage Box, with net/http and encoding/xml.
// The storage lives in one collection, the Options.URL; every request
// authenticates with HTTP Basic credentials.
//
//	atomicity story for WebDAV:
//	 - Put → PUT to <path>.pgsafe-tmp, then on Close MOVE it over <path>
//	   with Overwrite: T, so a failed upload never leaves a partial file
//	   under the final name.
//	 - Commit → MOVE tmp → final with Overwrite: F; the server refuses an
//	   existing final with 412 Precondition Failed.
//
// Listing walks collections with PROPFIND Depth: 1, because servers
// commonly refuse Depth: infinity. A PUT or MOVE into a missing collection
// fails with 409 Conflict, so missing parents are created with MKCOL first.
//
// Errors that mean "not found" wrap os.ErrNotExist; "exists" wraps
// os.ErrExist.
package webdav

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"strconv"
	"strings"
	"sync"

	pgsafestorage "github.com/vyruss/pgsafe/internal/storage"
)

// Options configure a Backend.
type Options struct {
	// URL is the collection that holds the storage, for example
	// https://u12345.your-storagebox.de/pgsafe. Scheme http or https.
	URL      string
	Username string
	Password string
}

// Backend implements storage.Backend against a WebDAV collection.
type Backend struct {
	base     url.URL // Path ends with "/"
	username string
	password string
	client   *http.Client

	// mu guards collections, the decoded paths of collections known to
	// exist, and is held while one is created, so concurrent writers send
	// one MKCOL per collection.
	mu          sync.Mutex
	collections map[string]bool
}

// New validates options. Does not contact the server.
func New(opts Options) (*Backend, error) {
	u, err := url.Parse(opts.URL)
	if err != nil {
		return nil, fmt.Errorf("webdav: URL %q: %w", opts.URL, err)
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("webdav: URL %q must be an http or https URL with a host", opts.URL)
	}
	u.Path = strings.TrimSuffix(u.Path, "/") + "/"
	u.RawPath = ""
	return &Backend{base: *u, username: opts.Username, password: opts.Password, client: &http.Client{},
		collections: map[string]bool{}}, nil
}

// Open creates the storage collection if it is missing. Idempotent. Its
// own parent must exist: collections above the storage URL may not be
// the account's to create.
func (r *Backend) Open(ctx context.Context) error {
	return r.mkcol(ctx, r.base.Path)
}

// Put returns a streaming WriteCloser for relPath. Closing it is the
// durability point: it finishes the upload to relPath.pgsafe-tmp and
// moves that over relPath.
func (r *Backend) Put(ctx context.Context, relPath string) (io.WriteCloser, error) {
	if relPath == "" {
		return nil, errors.New("webdav: relPath is required")
	}
	if err := r.mkcolParents(ctx, relPath); err != nil {
		return nil, err
	}
	tmp := relPath + ".pgsafe-tmp"
	pr, pw := io.Pipe()
	req, err := r.newRequest(ctx, http.MethodPut, r.abs(tmp), pr)
	if err != nil {
		return nil, err
	}
	done := make(chan error, 1)
	go func() {
		err := r.upload(req, tmp)
		_ = pr.CloseWithError(err)
		done <- err
	}()
	return &writeCloser{r: r, ctx: ctx, pw: pw, done: done, tmp: tmp, final: relPath}, nil
}

// upload sends the PUT request for tmp and checks the server stored it.
func (r *Backend) upload(req *http.Request, tmp string) error {
	resp, err := r.client.Do(req) //nolint:bodyclose,gosec // expect drains and closes the body; the URL is the operator's configured storage
	if err != nil {
		return fmt.Errorf("webdav: PUT %q: %w", tmp, err)
	}
	return expect(resp, http.MethodPut, tmp, http.StatusOK, http.StatusCreated, http.StatusNoContent)
}

type writeCloser struct {
	r          *Backend
	ctx        context.Context
	pw         *io.PipeWriter
	done       chan error
	tmp, final string
	closed     bool
}

func (w *writeCloser) Write(p []byte) (int, error) {
	return w.pw.Write(p)
}

// Close ends the upload and moves the temporary file over the final one.
// On failure it removes the temporary file.
func (w *writeCloser) Close() error {
	if w.closed {
		return nil
	}
	w.closed = true
	_ = w.pw.Close()
	if err := <-w.done; err != nil {
		_ = w.r.Delete(w.ctx, w.tmp)
		return err
	}
	if err := w.r.move(w.ctx, w.tmp, w.final, true); err != nil {
		_ = w.r.Delete(w.ctx, w.tmp)
		return err
	}
	return nil
}

// Commit moves tmp to final, refusing to overwrite an existing final.
func (r *Backend) Commit(ctx context.Context, tmp, final string) error {
	if err := r.mkcolParents(ctx, final); err != nil {
		return err
	}
	return r.move(ctx, tmp, final, false)
}

func (r *Backend) move(ctx context.Context, from, to string, overwrite bool) error {
	req, err := r.newRequest(ctx, "MOVE", r.abs(from), nil)
	if err != nil {
		return err
	}
	req.Header.Set("Destination", r.abs(to))
	req.Header.Set("Overwrite", map[bool]string{true: "T", false: "F"}[overwrite])
	resp, err := r.client.Do(req)
	if err != nil {
		return fmt.Errorf("webdav: MOVE %q: %w", from, err)
	}
	switch resp.StatusCode {
	case http.StatusPreconditionFailed:
		drain(resp)
		return fmt.Errorf("webdav: MOVE %q refuses to overwrite existing %q: %w", from, to, os.ErrExist)
	case http.StatusNotFound:
		drain(resp)
		return fmt.Errorf("webdav: MOVE %q: %w", from, os.ErrNotExist)
	}
	return expect(resp, "MOVE", from, http.StatusCreated, http.StatusNoContent)
}

// Get streams a file out for restore.
func (r *Backend) Get(ctx context.Context, relPath string) (io.ReadCloser, error) {
	req, err := r.newRequest(ctx, http.MethodGet, r.abs(relPath), nil)
	if err != nil {
		return nil, err
	}
	resp, err := r.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("webdav: GET %q: %w", relPath, err)
	}
	if resp.StatusCode == http.StatusOK {
		return resp.Body, nil
	}
	if resp.StatusCode == http.StatusNotFound {
		drain(resp)
		return nil, fmt.Errorf("webdav: Get %q: %w", relPath, os.ErrNotExist)
	}
	return nil, expect(resp, http.MethodGet, relPath, http.StatusOK)
}

// Stat reports size and modification time.
func (r *Backend) Stat(ctx context.Context, relPath string) (pgsafestorage.FileInfo, error) {
	entries, err := r.propfind(ctx, r.abs(relPath), "0")
	if err != nil {
		return pgsafestorage.FileInfo{}, fmt.Errorf("webdav: Stat %q: %w", relPath, err)
	}
	if len(entries) == 0 {
		return pgsafestorage.FileInfo{}, fmt.Errorf("webdav: Stat %q: empty PROPFIND response", relPath)
	}
	fi := entries[0].info
	fi.Path = relPath
	return fi, nil
}

// List enumerates the files under prefix recursively, leaving out
// collections and in-flight .pgsafe-tmp uploads. A missing prefix lists
// as empty.
func (r *Backend) List(ctx context.Context, prefix string) ([]pgsafestorage.FileInfo, error) {
	start := r.collection(prefix)
	var out []pgsafestorage.FileInfo
	for pending := []string{start}; len(pending) > 0; {
		dir := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		entries, err := r.propfind(ctx, r.urlFor(dir), "1")
		if errors.Is(err, os.ErrNotExist) {
			continue // the start is missing, or a collection vanished mid-walk
		}
		if err != nil {
			return nil, fmt.Errorf("webdav: List %q: %w", prefix, err)
		}
		for _, e := range entries {
			if strings.TrimSuffix(e.path, "/") == strings.TrimSuffix(dir, "/") {
				continue
			}
			if e.collection {
				pending = append(pending, strings.TrimSuffix(e.path, "/")+"/")
				continue
			}
			rel, ok := strings.CutPrefix(e.path, r.base.Path)
			if !ok {
				return nil, fmt.Errorf("webdav: List %q: %q is outside %q", prefix, e.path, r.base.Path)
			}
			if strings.Contains(path.Base(rel), ".pgsafe-tmp") {
				continue
			}
			e.info.Path = rel
			out = append(out, e.info)
		}
	}
	return out, nil
}

// Delete removes a single file. Surfaces os.ErrNotExist for absent files
// so callers can errors.Is-detect that case portably.
func (r *Backend) Delete(ctx context.Context, relPath string) error {
	req, err := r.newRequest(ctx, http.MethodDelete, r.abs(relPath), nil)
	if err != nil {
		return err
	}
	resp, err := r.client.Do(req)
	if err != nil {
		return fmt.Errorf("webdav: DELETE %q: %w", relPath, err)
	}
	if resp.StatusCode == http.StatusNotFound {
		drain(resp)
		return fmt.Errorf("webdav: Delete %q: %w", relPath, os.ErrNotExist)
	}
	return expect(resp, http.MethodDelete, relPath, http.StatusOK, http.StatusNoContent)
}

// mkcolParents creates every missing collection from the storage
// collection down to relPath's parent.
func (r *Backend) mkcolParents(ctx context.Context, relPath string) error {
	dir := r.base.Path
	if err := r.mkcol(ctx, dir); err != nil {
		return err
	}
	parent := path.Dir(relPath)
	if parent == "." {
		return nil
	}
	for _, seg := range strings.Split(parent, "/") {
		dir += seg + "/"
		if err := r.mkcol(ctx, dir); err != nil {
			return err
		}
	}
	return nil
}

// mkcol creates the collection at the decoded path dir unless it is known
// to exist. 405 Method Not Allowed means it already exists.
func (r *Backend) mkcol(ctx context.Context, dir string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.collections[dir] {
		return nil
	}
	req, err := r.newRequest(ctx, "MKCOL", r.urlFor(dir), nil)
	if err != nil {
		return err
	}
	resp, err := r.client.Do(req)
	if err != nil {
		return fmt.Errorf("webdav: MKCOL %q: %w", dir, err)
	}
	if resp.StatusCode == http.StatusMethodNotAllowed {
		drain(resp)
	} else if err := expect(resp, "MKCOL", dir, http.StatusCreated); err != nil {
		return err
	}
	r.collections[dir] = true
	return nil
}

// entry is one resource in a PROPFIND response.
type entry struct {
	path       string // decoded URL path
	collection bool
	info       pgsafestorage.FileInfo
}

// multistatus is the part of a 207 Multi-Status body pgSafe reads. Element
// names carry no namespace, so they match the DAV: elements whatever prefix
// the server uses.
type multistatus struct {
	Responses []struct {
		Href      string `xml:"href"`
		Propstats []struct {
			Status string `xml:"status"`
			Prop   struct {
				ResourceType struct {
					Collection *struct{} `xml:"collection"`
				} `xml:"resourcetype"`
				ContentLength string `xml:"getcontentlength"`
				LastModified  string `xml:"getlastmodified"`
			} `xml:"prop"`
		} `xml:"propstat"`
	} `xml:"response"`
}

const propfindBody = `<?xml version="1.0" encoding="utf-8"?>` +
	`<D:propfind xmlns:D="DAV:"><D:prop><D:resourcetype/><D:getcontentlength/><D:getlastmodified/></D:prop></D:propfind>`

// propfind asks for the resource type, size and modification time of the
// resource at target and, with depth "1", of its members.
func (r *Backend) propfind(ctx context.Context, target, depth string) ([]entry, error) {
	req, err := r.newRequest(ctx, "PROPFIND", target, strings.NewReader(propfindBody))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Depth", depth)
	req.Header.Set("Content-Type", "application/xml; charset=utf-8")
	resp, err := r.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("PROPFIND: %w", err)
	}
	if resp.StatusCode == http.StatusNotFound {
		drain(resp)
		return nil, os.ErrNotExist
	}
	if resp.StatusCode != http.StatusMultiStatus {
		return nil, expect(resp, "PROPFIND", target, http.StatusMultiStatus)
	}
	defer drain(resp)
	var ms multistatus
	if err := xml.NewDecoder(resp.Body).Decode(&ms); err != nil {
		return nil, fmt.Errorf("PROPFIND %s: decode: %w", target, err)
	}
	out := make([]entry, 0, len(ms.Responses))
	for _, resp := range ms.Responses {
		href, err := url.Parse(strings.TrimSpace(resp.Href))
		if err != nil {
			return nil, fmt.Errorf("PROPFIND %s: href %q: %w", target, resp.Href, err)
		}
		e := entry{path: href.Path}
		for _, ps := range resp.Propstats {
			if !strings.Contains(ps.Status, " 200") {
				continue
			}
			if ps.Prop.ResourceType.Collection != nil {
				e.collection = true
			}
			if s := strings.TrimSpace(ps.Prop.ContentLength); s != "" {
				if e.info.Size, err = strconv.ParseInt(s, 10, 64); err != nil {
					return nil, fmt.Errorf("PROPFIND %s: getcontentlength %q: %w", target, s, err)
				}
			}
			if s := strings.TrimSpace(ps.Prop.LastModified); s != "" {
				if e.info.ModTime, err = http.ParseTime(s); err != nil {
					return nil, fmt.Errorf("PROPFIND %s: getlastmodified %q: %w", target, s, err)
				}
			}
		}
		out = append(out, e)
	}
	return out, nil
}

// collection returns the decoded path of the collection at relDir.
func (r *Backend) collection(relDir string) string {
	if relDir == "" {
		return r.base.Path
	}
	return r.base.Path + strings.Trim(relDir, "/") + "/"
}

// abs returns the URL of the file at relPath.
func (r *Backend) abs(relPath string) string {
	return r.urlFor(r.base.Path + relPath)
}

// urlFor returns the URL of the decoded path p on the server.
func (r *Backend) urlFor(p string) string {
	u := r.base
	u.Path = p
	return u.String()
}

func (r *Backend) newRequest(ctx context.Context, method, target string, body io.Reader) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, target, body)
	if err != nil {
		return nil, fmt.Errorf("webdav: %s %s: %w", method, target, err)
	}
	req.SetBasicAuth(r.username, r.password)
	return req, nil
}

// expect returns nil when resp has one of the wanted statuses, and an
// error naming the request and the server's status otherwise. It always
// consumes and closes the body.
func expect(resp *http.Response, method, what string, want ...int) error {
	defer drain(resp)
	for _, w := range want {
		if resp.StatusCode == w {
			return nil
		}
	}
	return fmt.Errorf("webdav: %s %q: %s", method, what, resp.Status)
}

// drain reads the rest of resp's body and closes it, so the connection
// can be reused.
func drain(resp *http.Response) {
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
}
