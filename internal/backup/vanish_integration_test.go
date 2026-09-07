//go:build integration

package backup

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"filippo.io/age"

	"github.com/vyruss/pgsafe/internal/filter"
	"github.com/vyruss/pgsafe/internal/filter/pagechecksum"
	"github.com/vyruss/pgsafe/internal/pg"
	"github.com/vyruss/pgsafe/internal/pg/conn"
	"github.com/vyruss/pgsafe/internal/pg/pgtest"
	"github.com/vyruss/pgsafe/internal/storage/posix"
)

// TestRemoteParallelSkipsVanishedFile drops a table between the PGDATA
// listing and the file reads. The backup must succeed, the manifest
// must not name the vanished relation file, and storage must hold no
// object for it.
func TestRemoteParallelSkipsVanishedFile(t *testing.T) {
	t.Parallel()
	pgInst := pgtest.StartPG18(t)
	ctx := context.Background()

	pgInst.MustExec(t, `CREATE TABLE rp_vanish (id int)`)
	pgInst.MustExec(t, `INSERT INTO rp_vanish SELECT generate_series(1, 1000)`)
	pgInst.MustExec(t, `CHECKPOINT`)

	pool, err := conn.Connect(ctx, pgInst.SuperDSN)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer pool.Close()
	var rel string
	if err := pool.QueryRow(ctx, `SELECT pg_relation_filepath('rp_vanish')`).Scan(&rel); err != nil {
		t.Fatalf("pg_relation_filepath: %v", err)
	}

	cluster, err := pg.Open(ctx, pgInst.SuperDSN)
	if err != nil {
		t.Fatalf("pg.Open: %v", err)
	}
	defer cluster.Close()

	repoRoot := filepath.Join(t.TempDir(), "storage")
	if err := os.MkdirAll(repoRoot, 0o755); err != nil { //nolint:gosec
		t.Fatal(err)
	}
	if err := os.Symlink(pgInst.WALArchive, filepath.Join(repoRoot, "wal")); err != nil {
		t.Fatal(err)
	}
	storage, err := posix.New(posix.Options{Root: repoRoot})
	if err != nil {
		t.Fatalf("posix.New: %v", err)
	}
	if err := storage.Open(ctx); err != nil {
		t.Fatalf("storage.Open: %v", err)
	}
	id, _ := age.GenerateX25519Identity()
	chain, err := filter.NewChain(filter.Options{Codec: "gzip", Recipients: []age.Recipient{id.Recipient()}})
	if err != nil {
		t.Fatalf("filter.NewChain: %v", err)
	}

	res, err := Run(ctx, Options{
		Cluster:    cluster,
		Backend:    storage,
		Filter:     chain,
		Mode:       ModeRemoteParallel,
		Server:     "demo",
		Label:      "pgsafe-vanish-test",
		WALTimeout: 60 * time.Second,
		Now:        time.Now,
		RemoteParallel: RemoteParallelOptions{
			Pool:             pool,
			Workers:          2,
			PGVersion:        pgInst.Version,
			PageChecksumMode: pagechecksum.ModeOff,
			afterList: func() {
				pgInst.MustExec(t, `DROP TABLE rp_vanish`)
				for i := 0; i < 5; i++ {
					pgInst.MustExec(t, `CHECKPOINT`)
					var exists bool
					if err := pool.QueryRow(ctx, `SELECT pg_stat_file(current_setting('data_directory') || '/' || $1, true) IS NOT NULL`, rel).Scan(&exists); err != nil {
						t.Fatalf("pg_stat_file: %v", err)
					}
					if !exists {
						return
					}
				}
				t.Fatalf("precondition: %s still present after DROP TABLE and five checkpoints", rel)
			},
		},
	})
	if err != nil {
		t.Fatalf("backup.Run with a vanished file: %v", err)
	}

	manifestBytes, err := os.ReadFile(filepath.Join(repoRoot, res.BackupID, "backup_manifest"))
	if err != nil {
		t.Fatalf("read manifest: %v", err)
	}
	if strings.Contains(string(manifestBytes), `"`+rel+`"`) {
		t.Errorf("manifest still lists vanished file %s", rel)
	}
	if _, err := os.Stat(filepath.Join(repoRoot, res.BackupID, filepath.FromSlash(rel))); !os.IsNotExist(err) {
		t.Errorf("storage holds an object for vanished file %s (err=%v)", rel, err)
	}
}
