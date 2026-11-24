package backuptest_test

import (
	"context"
	"testing"
	"time"

	"github.com/vyruss/pgsafe/internal/backup/backuptest"
	"github.com/vyruss/pgsafe/internal/info"
	"github.com/vyruss/pgsafe/internal/storage/posix"
)

// TestSetNextLSNPlacesTheNextBackup: the backup written after SetNextLSN
// starts at that LSN, as info reads it back from the manifest.
func TestSetNextLSNPlacesTheNextBackup(t *testing.T) {
	ctx := context.Background()
	b, err := posix.New(posix.Options{Root: t.TempDir()})
	if err != nil {
		t.Fatalf("posix.New: %v", err)
	}
	if err := b.Open(ctx); err != nil {
		t.Fatalf("Open: %v", err)
	}
	bb := backuptest.New(ctx, b, "demo")
	bb.SetNextLSN(0x1A2B000028)
	id := bb.AddFull(time.Date(2026, 4, 1, 10, 0, 0, 0, time.UTC), "")

	recs, _, err := info.List(ctx, b)
	if err != nil {
		t.Fatalf("info.List: %v", err)
	}
	if len(recs) != 1 || recs[0].BackupID != id || recs[0].StartLSN != "1A/2B000028" {
		t.Fatalf("records = %+v, want %s starting at 1A/2B000028", recs, id)
	}
}
