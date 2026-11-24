package storage_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"testing"

	"github.com/vyruss/pgsafe/internal/storage"
)

// deleteRecorder is a storage.Backend that records Delete calls and fails
// the paths listed in errs. Only Delete is called by DeleteAll.
type deleteRecorder struct {
	storage.Backend
	deleted []string
	errs    map[string]error
}

func (m *deleteRecorder) Delete(_ context.Context, relPath string) error {
	if err := m.errs[relPath]; err != nil {
		return err
	}
	m.deleted = append(m.deleted, relPath)
	return nil
}

// batchRecorder adds DeleteMany, so it is a storage.BatchDeleter.
type batchRecorder struct {
	deleteRecorder
	batches [][]string
}

func (m *batchRecorder) DeleteMany(_ context.Context, relPaths []string) error {
	m.batches = append(m.batches, relPaths)
	return nil
}

func TestDeleteAllDeletesEachPathWithoutBatchSupport(t *testing.T) {
	t.Parallel()
	b := &deleteRecorder{}
	paths := []string{"a/1", "a/2", "wal/00000001/x"}
	if err := storage.DeleteAll(context.Background(), b, paths); err != nil {
		t.Fatalf("DeleteAll: %v", err)
	}
	if !slices.Equal(b.deleted, paths) {
		t.Errorf("deleted = %v, want %v", b.deleted, paths)
	}
}

func TestDeleteAllSkipsAbsentObjects(t *testing.T) {
	t.Parallel()
	b := &deleteRecorder{errs: map[string]error{
		"gone": fmt.Errorf("posix: Delete %q: %w", "gone", os.ErrNotExist),
	}}
	if err := storage.DeleteAll(context.Background(), b, []string{"a", "gone", "b"}); err != nil {
		t.Fatalf("DeleteAll: %v", err)
	}
	if want := []string{"a", "b"}; !slices.Equal(b.deleted, want) {
		t.Errorf("deleted = %v, want %v", b.deleted, want)
	}
}

func TestDeleteAllStopsAtTheFirstOtherError(t *testing.T) {
	t.Parallel()
	boom := errors.New("permission denied")
	b := &deleteRecorder{errs: map[string]error{"b": boom}}
	err := storage.DeleteAll(context.Background(), b, []string{"a", "b", "c"})
	if !errors.Is(err, boom) {
		t.Fatalf("DeleteAll err = %v, want %v", err, boom)
	}
	if want := []string{"a"}; !slices.Equal(b.deleted, want) {
		t.Errorf("deleted = %v, want %v", b.deleted, want)
	}
}

func TestDeleteAllHandsEveryPathToDeleteMany(t *testing.T) {
	t.Parallel()
	b := &batchRecorder{}
	paths := []string{"a/1", "a/2", "a/3"}
	if err := storage.DeleteAll(context.Background(), b, paths); err != nil {
		t.Fatalf("DeleteAll: %v", err)
	}
	if len(b.batches) != 1 || !slices.Equal(b.batches[0], paths) {
		t.Errorf("DeleteMany calls = %v, want one call with %v", b.batches, paths)
	}
	if len(b.deleted) != 0 {
		t.Errorf("Delete called for %v; a BatchDeleter should get every path", b.deleted)
	}
}

// listRecorder is a storage.Backend whose List records its prefix and
// returns files, or err when set.
type listRecorder struct {
	storage.Backend
	files  []storage.FileInfo
	err    error
	listed []string
}

func (m *listRecorder) List(_ context.Context, prefix string) ([]storage.FileInfo, error) {
	m.listed = append(m.listed, prefix)
	return m.files, m.err
}

// prefixRecorder adds ListPrefix, so it is a storage.PrefixLister.
type prefixRecorder struct {
	listRecorder
	prefixes []string
}

func (m *prefixRecorder) ListPrefix(_ context.Context, prefix string) ([]storage.FileInfo, error) {
	m.prefixes = append(m.prefixes, prefix)
	return []storage.FileInfo{{Path: prefix + "1"}}, nil
}

func paths(files []storage.FileInfo) []string {
	out := make([]string, 0, len(files))
	for _, f := range files {
		out = append(out, f.Path)
	}
	return out
}

func TestListPrefixFiltersTheDirectoryWithoutPrefixSupport(t *testing.T) {
	t.Parallel()
	b := &listRecorder{files: []storage.FileInfo{
		{Path: "wal/00000001/A-1"}, {Path: "wal/00000001/AB-1"},
		{Path: "wal/00000001/A-2"}, {Path: "wal/00000001/B-1"},
	}}
	got, err := storage.ListPrefix(context.Background(), b, "wal/00000001/A-")
	if err != nil {
		t.Fatalf("ListPrefix: %v", err)
	}
	if want := []string{"wal/00000001/A-1", "wal/00000001/A-2"}; !slices.Equal(paths(got), want) {
		t.Errorf("ListPrefix = %v, want %v", paths(got), want)
	}
	if want := []string{"wal/00000001"}; !slices.Equal(b.listed, want) {
		t.Errorf("List called with %v, want %v", b.listed, want)
	}
}

func TestListPrefixReturnsTheListError(t *testing.T) {
	t.Parallel()
	b := &listRecorder{err: fmt.Errorf("posix: List %q: %w", "wal/00000001", os.ErrNotExist)}
	if _, err := storage.ListPrefix(context.Background(), b, "wal/00000001/A-"); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("ListPrefix error = %v, want os.ErrNotExist", err)
	}
}

func TestListPrefixUsesPrefixLister(t *testing.T) {
	t.Parallel()
	b := &prefixRecorder{}
	got, err := storage.ListPrefix(context.Background(), b, "wal/00000001/A-")
	if err != nil {
		t.Fatalf("ListPrefix: %v", err)
	}
	if want := []string{"wal/00000001/A-1"}; !slices.Equal(paths(got), want) {
		t.Errorf("ListPrefix = %v, want %v", paths(got), want)
	}
	if want := []string{"wal/00000001/A-"}; !slices.Equal(b.prefixes, want) {
		t.Errorf("ListPrefix called with %v, want %v", b.prefixes, want)
	}
	if len(b.listed) != 0 {
		t.Errorf("List called with %v, want no call", b.listed)
	}
}
