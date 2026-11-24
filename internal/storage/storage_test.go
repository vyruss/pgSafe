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
