package backup_test

import (
	"archive/tar"
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"filippo.io/age"

	"github.com/vyruss/pgsafe/internal/backup"
	"github.com/vyruss/pgsafe/internal/backup/backuptest"
	"github.com/vyruss/pgsafe/internal/filter"
	"github.com/vyruss/pgsafe/internal/manifest"
	"github.com/vyruss/pgsafe/internal/pg/identity"
	"github.com/vyruss/pgsafe/internal/storage/posix"
	"github.com/vyruss/pgsafe/internal/wal/archive"
)

// TestRunRejectsIncrementalOutsideSimpleMode pins the contract that an
// incremental request in a mode without an incremental driver fails
// before any PG-side call, instead of silently producing a full backup.
func TestRunRejectsIncrementalOutsideSimpleMode(t *testing.T) {
	t.Parallel()
	storage, err := posix.New(posix.Options{Root: t.TempDir()})
	if err != nil {
		t.Fatalf("posix.New: %v", err)
	}
	if err := storage.Open(context.Background()); err != nil {
		t.Fatalf("Open: %v", err)
	}
	id, _ := age.GenerateX25519Identity()
	chain, err := filter.NewChain(filter.Options{Codec: "gzip", Recipients: []age.Recipient{id.Recipient()}})
	if err != nil {
		t.Fatalf("filter.NewChain: %v", err)
	}
	rec := &callRecorder{}
	for _, mode := range []backup.Mode{backup.ModeRemoteParallel, backup.ModeWorker} {
		_, err := backup.Run(context.Background(), backup.Options{
			Cluster:        &fakeCluster{rec: rec},
			Backend:        storage,
			Filter:         chain,
			Mode:           mode,
			Type:           backup.TypeIncremental,
			ParentBackupID: "20260101T000000F",
		})
		if !errors.Is(err, backup.ErrIncrementalMode) {
			t.Errorf("mode %q: err = %v, want ErrIncrementalMode", mode, err)
		}
	}
	if calls := rec.snapshot(); len(calls) != 0 {
		t.Errorf("rejection must precede any PG-side call; got %v", calls)
	}
	_, err = backup.Run(context.Background(), backup.Options{
		Cluster: &fakeCluster{rec: rec},
		Backend: storage,
		Filter:  chain,
		Mode:    backup.ModeSimple,
		Type:    backup.TypeIncremental,
	})
	if errors.Is(err, backup.ErrIncrementalMode) {
		t.Errorf("simple mode must not be rejected as an unsupported incremental mode: %v", err)
	}
}

// TestRunResolvesLatestParent: --parent=latest must pick the newest
// backup by start time, not by lexical ID. An incremental's ID starts
// with its parent's ID, so lexical order would rank a fresh incremental
// on an old chain below a full backup taken in between.
func TestRunResolvesLatestParent(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "storage")
	storage, err := posix.New(posix.Options{Root: root})
	if err != nil {
		t.Fatalf("posix.New: %v", err)
	}
	if err := storage.Open(ctx); err != nil {
		t.Fatalf("Open: %v", err)
	}
	b := backuptest.New(ctx, storage, "demo")
	oldFull := b.AddFull(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), "")
	b.AddFull(time.Date(2026, 1, 3, 0, 0, 0, 0, time.UTC), "")
	newest := b.AddIncremental(oldFull, time.Date(2026, 1, 5, 0, 0, 0, 0, time.UTC), "")

	const segSize = 16 * 1024 * 1024
	startLSN := manifest.LSN(0x3000028)
	stopLSN := manifest.LSN(0x3000200)
	rec := &callRecorder{}
	stream := &fakeStream{rec: rec,
		headers: []*tar.Header{{Name: "backup_label", Typeflag: tar.TypeReg, ModTime: time.Now()}},
		bodies:  [][]byte{[]byte(fixtureLabel(startLSN, 1))},
	}
	stream.headers[0].Size = int64(len(stream.bodies[0]))
	cluster := &fakeCluster{rec: rec, stream: stream, id: identity.Identity{
		SystemIdentifier: 12345, Timeline: 1, CheckpointLSN: startLSN, WALSegmentSize: segSize,
	}}
	walBody := []byte("walbytes")
	walPath := filepath.Join(root, archive.SegmentKey(1, backup.WALSegmentName(1, stopLSN, segSize), sha256.Sum256(walBody), "zstd"))
	if err := os.MkdirAll(filepath.Dir(walPath), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(walPath, walBody, 0o600); err != nil {
		t.Fatal(err)
	}
	id, _ := age.GenerateX25519Identity()
	chain, err := filter.NewChain(filter.Options{Codec: "gzip", Recipients: []age.Recipient{id.Recipient()}})
	if err != nil {
		t.Fatalf("filter.NewChain: %v", err)
	}

	res, err := backup.Run(ctx, backup.Options{
		Cluster:        cluster,
		Backend:        storage,
		Filter:         chain,
		Mode:           backup.ModeSimple,
		Type:           backup.TypeIncremental,
		ParentBackupID: backup.ParentLatest,
		Server:         "demo",
		StopLSN:        func(context.Context) (manifest.LSN, error) { return stopLSN, nil },
		Now:            func() time.Time { return time.Date(2026, 2, 1, 12, 0, 0, 0, time.UTC) },
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if want := newest + "_20260201T120000I"; res.BackupID != want {
		t.Errorf("BackupID = %q, want %q (chained to the newest backup by start time)", res.BackupID, want)
	}
}
