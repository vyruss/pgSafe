package retention

import (
	"context"
	"fmt"
	"path"

	"github.com/vyruss/pgsafe/internal/backup"
	"github.com/vyruss/pgsafe/internal/manifest"
	"github.com/vyruss/pgsafe/internal/storage"
	"github.com/vyruss/pgsafe/internal/wal/archive"
)

// DefaultWALSegmentSize is the byte size used to translate
// OldestNeededLSN → cutoff segment name. PG's universal default is 16
// MiB; clusters using non-default segment sizes are extraordinarily
// rare. Configurable knob deferred until a real customer hits it.
const DefaultWALSegmentSize int64 = 16 * 1024 * 1024

// PruneResult summarises one prune execution.
type PruneResult struct {
	BackupsDeleted     []string `json:"backups_deleted"`
	FilesDeleted       int      `json:"files_deleted"`
	WALSegmentsDeleted []string `json:"wal_segments_deleted,omitempty"`
}

// Prune executes a Plan against the storage backend: it deletes every
// file of each expirable backup, then the archived WAL before
// Plan.OldestNeededLSN. Deletes go through storage.DeleteAll, which uses
// the backend's batch delete when it has one.
//
// dryRun=true returns a fully-populated PruneResult describing what
// WOULD be deleted, without touching the backend.
func Prune(ctx context.Context, b storage.Backend, plan Plan, dryRun bool) (PruneResult, error) {
	res := PruneResult{}
	for _, id := range plan.ExpirableBackupIDs {
		files, err := b.List(ctx, id)
		if err != nil {
			return res, fmt.Errorf("prune: list %s: %w", id, err)
		}
		paths := make([]string, len(files))
		for i, fi := range files {
			paths[i] = fi.Path
		}
		if !dryRun {
			if err := storage.DeleteAll(ctx, b, paths); err != nil {
				return res, fmt.Errorf("prune: delete backup %s: %w", id, err)
			}
		}
		res.FilesDeleted += len(paths)
		res.BackupsDeleted = append(res.BackupsDeleted, id)
	}
	walDeleted, err := pruneWAL(ctx, b, plan.OldestNeededLSN, dryRun)
	if err != nil {
		return res, err
	}
	res.WALSegmentsDeleted = walDeleted
	return res, nil
}

// pruneWAL deletes every archived object under wal/ that belongs to a
// segment before the one holding oldest. An object's segment is the
// first 24 characters of its name, which covers segments, .partial and
// .backup files, and the .tmp object an interrupted archive-push leaves
// behind; .history files do not start with a segment name and are kept.
// Characters 9 to 24 are the log number and the segment within that log,
// so comparing them with the same characters of the name of the segment
// holding oldest orders segments on every timeline.
//
// oldest=0 means "no kept backups" — refuse to prune WAL in that
// case (the operator would lose every restore point).
func pruneWAL(ctx context.Context, b storage.Backend, oldest manifest.LSN, dryRun bool) ([]string, error) {
	if uint64(oldest) == 0 {
		return nil, nil
	}
	walEntries, err := b.List(ctx, "wal")
	if err != nil {
		return nil, fmt.Errorf("prune: list wal: %w", err)
	}
	cutoff := backup.WALSegmentName(0, oldest, DefaultWALSegmentSize)[8:]
	var doomed []string
	for _, fi := range walEntries {
		name := path.Base(fi.Path)
		if len(name) >= 24 && archive.IsSegmentName(name[:24]) && name[8:24] < cutoff {
			doomed = append(doomed, fi.Path)
		}
	}
	if !dryRun {
		if err := storage.DeleteAll(ctx, b, doomed); err != nil {
			return nil, fmt.Errorf("prune: delete wal: %w", err)
		}
	}
	return doomed, nil
}
