// Package storage defines the Backend interface that every backup storage
// driver implements. ships a single driver (POSIX); adds S3,
// Azure, GCS, SFTP behind the same interface.
//
// The interface is locked per  and is
// a contract — it must still hold when cloud drivers land. Any
// driver-specific knobs go on the driver's constructor (e.g. posix.Options),
// never on the interface.
package storage

import (
	"context"
	"errors"
	"io"
	"os"
	"path"
	"strings"
	"time"
)

// FileInfo describes one file in a storage. Returned by Stat and List.
type FileInfo struct {
	Path    string
	Size    int64
	ModTime time.Time
}

// Backend is the abstract storage seam. Implementations carry their own
// configuration; callers only see this interface.
type Backend interface {
	// Open creates or opens the storage. Idempotent.
	Open(ctx context.Context) error

	// Put streams a file into the storage at relPath. Closing the returned
	// writer is the durability point: on POSIX this is fsync(file)+fsync(dir);
	// on object stores it will be CompleteMultipartUpload.
	Put(ctx context.Context, relPath string) (io.WriteCloser, error)

	// Commit atomic-renames a tmp file (the one Put just produced) to the
	// final name. POSIX: rename(2) + fsync(dir). Object stores: conditional
	// copy + delete. Refuses to overwrite an existing final file.
	Commit(ctx context.Context, tmp, final string) error

	// Get streams a file out of the storage for restore.
	Get(ctx context.Context, relPath string) (io.ReadCloser, error)

	// Stat reports existence and size.
	Stat(ctx context.Context, relPath string) (FileInfo, error)

	// List enumerates files under prefix. Recursive.
	List(ctx context.Context, prefix string) ([]FileInfo, error)

	// Delete removes a single object at relPath. Returns os.ErrNotExist
	// (wrapped) when the object is absent. added this for `pgsafe
	// prune`; it is the only mutating operation introduces beyond
	// the existing Put/Commit pair.
	Delete(ctx context.Context, relPath string) error
}

// BatchDeleter is implemented by backends that can delete many objects
// in one request. Callers use DeleteAll, which uses it when present.
type BatchDeleter interface {
	// DeleteMany removes every object in relPaths. An absent object is
	// not an error.
	DeleteMany(ctx context.Context, relPaths []string) error
}

// DeleteAll removes every object in relPaths: in one DeleteMany call
// when b is a BatchDeleter, otherwise with one Delete per path, stopping
// at the first error. An absent object is not an error, so a delete that
// was interrupted can be run again.
func DeleteAll(ctx context.Context, b Backend, relPaths []string) error {
	if bd, ok := b.(BatchDeleter); ok {
		return bd.DeleteMany(ctx, relPaths)
	}
	for _, p := range relPaths {
		if err := b.Delete(ctx, p); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}

// PrefixLister is implemented by backends that can list the objects whose
// path starts with any string, not only with a directory. Callers use
// ListPrefix, which uses it when present.
type PrefixLister interface {
	// ListPrefix enumerates every object whose storage-relative path
	// starts with prefix.
	ListPrefix(ctx context.Context, prefix string) ([]FileInfo, error)
}

// ListPrefix returns every file whose storage-relative path starts with
// prefix: from one ListPrefix call when b is a PrefixLister, otherwise by
// listing the directory that holds prefix and keeping the matches. An
// object store answers a prefix listing with the matching keys only, so
// its cost does not grow with the rest of the directory.
func ListPrefix(ctx context.Context, b Backend, prefix string) ([]FileInfo, error) {
	if pl, ok := b.(PrefixLister); ok {
		return pl.ListPrefix(ctx, prefix)
	}
	all, err := b.List(ctx, path.Dir(prefix))
	if err != nil {
		return nil, err
	}
	var out []FileInfo
	for _, fi := range all {
		if strings.HasPrefix(fi.Path, prefix) {
			out = append(out, fi)
		}
	}
	return out, nil
}
