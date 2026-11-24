package retention_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"sort"
	"testing"
	"time"

	"github.com/vyruss/pgsafe/internal/backup/backuptest"
	"github.com/vyruss/pgsafe/internal/info"
	"github.com/vyruss/pgsafe/internal/retention"
	"github.com/vyruss/pgsafe/internal/storage/posix"
)

// TestPruneRemovesExpirableBackupsAndKeepsSurvivors: build 3 fulls,
// keep 1, run Prune, assert the 2 oldest are gone (List shows them
// missing) and the most-recent is intact.
func TestPruneRemovesExpirableBackupsAndKeepsSurvivors(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	root := t.TempDir()
	b, err := posix.New(posix.Options{Root: root})
	if err != nil {
		t.Fatalf("posix.New: %v", err)
	}
	if err := b.Open(ctx); err != nil {
		t.Fatalf("Open: %v", err)
	}
	bb := backuptest.New(ctx, b, "demo")
	t0 := time.Date(2026, 4, 1, 10, 0, 0, 0, time.UTC)
	bb.AddFull(t0, "")
	bb.AddFull(t0.Add(24*time.Hour), "")
	bb.AddFull(t0.Add(48*time.Hour), "")

	recs, _, err := info.List(ctx, b)
	if err != nil {
		t.Fatalf("info.List: %v", err)
	}
	plan, err := retention.Evaluate(recs, retention.Policy{KeepFulls: 1, Now: t0.Add(72 * time.Hour)})
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	if len(plan.ExpirableBackupIDs) != 2 {
		t.Fatalf("expected 2 expirable, got %d", len(plan.ExpirableBackupIDs))
	}

	res, err := retention.Prune(ctx, b, plan, false)
	if err != nil {
		t.Fatalf("Prune: %v", err)
	}
	if len(res.BackupsDeleted) != 2 {
		t.Errorf("BackupsDeleted len = %d, want 2", len(res.BackupsDeleted))
	}
	for _, id := range plan.ExpirableBackupIDs {
		if _, err := b.Stat(ctx, id+"/PG_VERSION"); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("expirable backup %s/PG_VERSION still exists; err=%v", id, err)
		}
	}
	for _, id := range plan.KeptBackupIDs {
		if _, err := b.Stat(ctx, id+"/PG_VERSION"); err != nil {
			t.Errorf("kept backup %s/PG_VERSION missing: %v", id, err)
		}
	}
}

// TestPruneDryRunReportsButPreservesEverything: --dry-run produces
// the same BackupsDeleted/FilesDeleted summary but no files are
// removed.
func TestPruneDryRunReportsButPreservesEverything(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	root := t.TempDir()
	b, err := posix.New(posix.Options{Root: root})
	if err != nil {
		t.Fatalf("posix.New: %v", err)
	}
	if err := b.Open(ctx); err != nil {
		t.Fatalf("Open: %v", err)
	}
	bb := backuptest.New(ctx, b, "demo")
	t0 := time.Date(2026, 4, 1, 10, 0, 0, 0, time.UTC)
	bb.AddFull(t0, "")
	bb.AddFull(t0.Add(24*time.Hour), "")

	recs, _, err := info.List(ctx, b)
	if err != nil {
		t.Fatalf("info.List: %v", err)
	}
	plan, err := retention.Evaluate(recs, retention.Policy{KeepFulls: 1, Now: t0.Add(48 * time.Hour)})
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}

	res, err := retention.Prune(ctx, b, plan, true)
	if err != nil {
		t.Fatalf("Prune dry-run: %v", err)
	}
	if len(res.BackupsDeleted) == 0 {
		t.Errorf("dry-run BackupsDeleted should be non-empty (the would-be plan)")
	}
	for _, id := range plan.ExpirableBackupIDs {
		if _, err := b.Stat(ctx, id+"/PG_VERSION"); err != nil {
			t.Errorf("dry-run touched expirable %s/PG_VERSION; err=%v", id, err)
		}
	}
}

// TestPruneWALDeletesArchivedFilesBeforeTheKeptBackup: every archived
// object named after a segment before the kept backup's start segment
// (segments on any timeline, .backup files, and the .tmp object an
// interrupted archive-push leaves behind) is deleted. The start segment,
// everything after it and timeline .history files stay. --dry-run
// reports the same objects and deletes none of them.
func TestPruneWALDeletesArchivedFilesBeforeTheKeptBackup(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	b, err := posix.New(posix.Options{Root: t.TempDir()})
	if err != nil {
		t.Fatalf("posix.New: %v", err)
	}
	if err := b.Open(ctx); err != nil {
		t.Fatalf("Open: %v", err)
	}
	bb := backuptest.New(ctx, b, "demo")
	t0 := time.Date(2026, 4, 1, 10, 0, 0, 0, time.UTC)
	bb.AddFull(t0, "")
	bb.AddFull(t0.Add(48*time.Hour), "") // kept; starts at 0/3200028, in segment 000000010000000000000003

	seg2 := bb.AddWALFile(1, "000000010000000000000002", []byte("seg2"))
	staleTmp := seg2 + ".0123456789abcdef.tmp"
	w, err := b.Put(ctx, staleTmp)
	if err != nil {
		t.Fatalf("Put %s: %v", staleTmp, err)
	}
	if _, err := w.Write([]byte("interrupted push")); err != nil {
		t.Fatalf("Write %s: %v", staleTmp, err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close %s: %v", staleTmp, err)
	}
	gone := []string{
		bb.AddWALFile(1, "000000010000000000000001", []byte("seg1")),
		seg2,
		bb.AddWALFile(1, "000000010000000000000002.00000028.backup", []byte("older backup")),
		staleTmp,
		bb.AddWALFile(2, "000000020000000000000002", []byte("tli2 seg2")),
	}
	kept := []string{
		bb.AddWALFile(1, "000000010000000000000003", []byte("seg3")),
		bb.AddWALFile(1, "000000010000000000000003.00200028.backup", []byte("kept backup")),
		bb.AddWALFile(1, "0000000100000001000000A0", []byte("later log file")),
		bb.AddWALFile(2, "00000002.history", []byte("1\t0/3300000\tno recovery target specified\n")),
	}
	sort.Strings(gone)

	recs, _, err := info.List(ctx, b)
	if err != nil {
		t.Fatalf("info.List: %v", err)
	}
	plan, err := retention.Evaluate(recs, retention.Policy{KeepFulls: 1, Now: t0.Add(72 * time.Hour)})
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}

	dry, err := retention.Prune(ctx, b, plan, true)
	if err != nil {
		t.Fatalf("Prune dry-run: %v", err)
	}
	sort.Strings(dry.WALSegmentsDeleted)
	if !slices.Equal(dry.WALSegmentsDeleted, gone) {
		t.Errorf("dry-run WAL list = %v, want %v", dry.WALSegmentsDeleted, gone)
	}
	for _, k := range gone {
		if _, err := b.Stat(ctx, k); err != nil {
			t.Errorf("dry-run deleted %s: %v", k, err)
		}
	}

	res, err := retention.Prune(ctx, b, plan, false)
	if err != nil {
		t.Fatalf("Prune: %v", err)
	}
	sort.Strings(res.WALSegmentsDeleted)
	if !slices.Equal(res.WALSegmentsDeleted, gone) {
		t.Errorf("WAL deleted = %v, want %v", res.WALSegmentsDeleted, gone)
	}
	for _, k := range gone {
		if _, err := b.Stat(ctx, k); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("%s still exists after prune; err=%v", k, err)
		}
	}
	for _, k := range kept {
		if _, err := b.Stat(ctx, k); err != nil {
			t.Errorf("%s deleted by prune: %v", k, err)
		}
	}
}

// TestPruneWALAboveTheFirstLogFile: a WAL file name holds the log number
// and the segment within that log as separate 8-digit hex fields, so the
// kept backup starting at 1A/2B000028 is in segment
// 000000010000001A0000002B, and 0000000100000019000000FF is older than it.
func TestPruneWALAboveTheFirstLogFile(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	b, err := posix.New(posix.Options{Root: t.TempDir()})
	if err != nil {
		t.Fatalf("posix.New: %v", err)
	}
	if err := b.Open(ctx); err != nil {
		t.Fatalf("Open: %v", err)
	}
	bb := backuptest.New(ctx, b, "demo")
	t0 := time.Date(2026, 4, 1, 10, 0, 0, 0, time.UTC)
	bb.AddFull(t0, "")
	bb.SetNextLSN(0x1A2B000028)
	bb.AddFull(t0.Add(48*time.Hour), "")
	gone := []string{
		bb.AddWALFile(1, "0000000100000019000000FF", []byte("19/FF")),
		bb.AddWALFile(1, "000000010000001A0000002A", []byte("1A/2A")),
	}
	kept := []string{
		bb.AddWALFile(1, "000000010000001A0000002B", []byte("1A/2B")),
		bb.AddWALFile(1, "000000010000001B00000000", []byte("1B/00")),
	}
	sort.Strings(gone)

	recs, _, err := info.List(ctx, b)
	if err != nil {
		t.Fatalf("info.List: %v", err)
	}
	plan, err := retention.Evaluate(recs, retention.Policy{KeepFulls: 1, Now: t0.Add(72 * time.Hour)})
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	res, err := retention.Prune(ctx, b, plan, false)
	if err != nil {
		t.Fatalf("Prune: %v", err)
	}
	sort.Strings(res.WALSegmentsDeleted)
	if !slices.Equal(res.WALSegmentsDeleted, gone) {
		t.Errorf("WAL deleted = %v, want %v", res.WALSegmentsDeleted, gone)
	}
	for _, k := range kept {
		if _, err := b.Stat(ctx, k); err != nil {
			t.Errorf("%s deleted by prune: %v", k, err)
		}
	}
}

func ExampleEvaluate() {
	t := time.Date(2026, 4, 1, 10, 0, 0, 0, time.UTC)
	recs := []info.BackupRecord{
		{BackupID: "20260401T100000F", Type: "full", Server: "demo", StopTime: t},
		{BackupID: "20260402T100000F", Type: "full", Server: "demo", StopTime: t.Add(24 * time.Hour)},
	}
	plan, _ := retention.Evaluate(recs, retention.Policy{KeepFulls: 1, Now: t.Add(48 * time.Hour)})
	fmt.Printf("expirable=%d kept=%d\n", len(plan.ExpirableBackupIDs), len(plan.KeptBackupIDs))
	// Output: expirable=1 kept=1
}
