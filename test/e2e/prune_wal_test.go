//go:build e2e

package e2e_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"filippo.io/age"
	"github.com/jackc/pgx/v5"
	"github.com/vyruss/pgsafe/internal/pg/pgtest"
)

// TestE2EPruneDeletesArchivedWALBeforeTheKeptBackup: a PG 18 cluster
// started in WAL file 000000010000001A00000000, so the log and segment
// fields of every file name are nonzero, archives WAL in pgSafe's
// wal/<TLI>/<name>-<sha256> layout across two full backups.
// `pgsafe prune --keep-fulls 1` deletes the first backup
// and every archived file before the second backup's start segment,
// which is read from the .backup history file PostgreSQL archives, and
// keeps every other archived file. The second backup then restores with
// an empty pg_wal and replays all 400 rows through archive-get, so prune
// kept every segment that restore needs.
func TestE2EPruneDeletesArchivedWALBeforeTheKeptBackup(t *testing.T) {
	pg := pgtest.StartPGFromWALFile(t, 18, "000000010000001A00000000")
	bin := pgsafeBinary(t)
	ctx := context.Background()

	id, err := age.GenerateX25519Identity()
	if err != nil {
		t.Fatalf("GenerateX25519Identity: %v", err)
	}
	cfgDir := t.TempDir()
	repoDir := filepath.Join(cfgDir, "storage")
	if err := os.MkdirAll(repoDir, 0o777); err != nil { //nolint:gosec
		t.Fatalf("mkdir storage: %v", err)
	}
	if err := os.Chmod(repoDir, 0o777); err != nil { //nolint:gosec
		t.Fatalf("chmod storage: %v", err)
	}
	walDir := filepath.Join(repoDir, "wal")
	if err := os.Symlink(pg.WALArchive, walDir); err != nil {
		t.Fatalf("symlink wal: %v", err)
	}
	configPath := filepath.Join(cfgDir, "pgsafe.yaml")
	if err := os.WriteFile(configPath, []byte(fmt.Sprintf(e2eConfigTemplate, pg.SuperDSN, repoDir, id.Recipient().String())), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	identityPath := filepath.Join(cfgDir, "identity.txt")
	if err := os.WriteFile(identityPath, []byte(id.String()+"\n"), 0o600); err != nil {
		t.Fatalf("write identity: %v", err)
	}
	runPgsafe(t, bin, "server", "add", "--config", configPath)

	conn, err := pgx.Connect(ctx, pg.SuperDSN)
	if err != nil {
		t.Fatalf("pgx.Connect: %v", err)
	}
	defer func() { _ = conn.Close(ctx) }()
	query := func(sql string) string {
		var s string
		if err := conn.QueryRow(ctx, sql).Scan(&s); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		return s
	}

	mustExec(t, conn, `CREATE TABLE pgsafe_archive (id int PRIMARY KEY, payload text)`)
	mustExec(t, conn, `INSERT INTO pgsafe_archive SELECT i, repeat('x', 64) FROM generate_series(1, 100) AS i`)
	waitArchived(t, query)
	runPgsafe(t, bin, "backup", "--config", configPath, "--type", "full")
	mustExec(t, conn, `INSERT INTO pgsafe_archive SELECT i, repeat('x', 64) FROM generate_series(101, 200) AS i`)
	waitArchived(t, query)
	runPgsafe(t, bin, "backup", "--config", configPath, "--type", "full")
	mustExec(t, conn, `INSERT INTO pgsafe_archive SELECT i, repeat('y', 64) FROM generate_series(201, 400) AS i`)
	waitArchived(t, query)

	backups := backupDirs(t, repoDir)
	if len(backups) != 2 {
		t.Fatalf("backups before prune = %v, want 2", backups)
	}
	tliDir := filepath.Join(pg.WALArchive, "00000001")
	before := dirNames(t, tliDir)
	var historyFiles []string
	for _, n := range before {
		if strings.Contains(n, ".backup-") {
			historyFiles = append(historyFiles, n)
		}
	}
	if len(historyFiles) != 2 {
		t.Fatalf(".backup history files = %v, want one per backup", historyFiles)
	}
	cutoff := historyFiles[1][:24] // dirNames is sorted, so this is the second backup's start segment
	var gone, kept []string
	for _, n := range before {
		if n[:24] < cutoff {
			gone = append(gone, n)
		} else {
			kept = append(kept, n)
		}
	}
	if !slices.Contains(gone, historyFiles[0]) {
		t.Fatalf("first backup's history file %s is not before cutoff %s", historyFiles[0], cutoff)
	}

	stdout, _ := runPgsafe(t, bin, "prune", "--config", configPath, "--keep-fulls", "1")
	for _, want := range []string{"deleted 1 backup(s)", fmt.Sprintf(" %d WAL segment(s)", len(gone))} {
		if !strings.Contains(stdout, want) {
			t.Errorf("prune output %q does not contain %q", stdout, want)
		}
	}
	if out, _ := runPgsafe(t, bin, "info", "--config", configPath); strings.Contains(out, backups[0]) || !strings.Contains(out, backups[1]) {
		t.Errorf("info after prune = %q, want only %s", out, backups[1])
	}
	if got := dirNames(t, tliDir); !slices.Equal(got, kept) {
		t.Errorf("archive after prune = %v\nwant %v", got, kept)
	}

	restoreThroughArchiveGet(t, pg.WALArchive, walDir, bin, configPath, identityPath)
}

// backupDirs returns the sorted names of the full-backup directories in
// a POSIX storage. Prune leaves a deleted backup's empty directory
// behind, so after a prune use `pgsafe info` instead.
func backupDirs(t *testing.T, repoDir string) []string {
	t.Helper()
	var out []string
	for _, n := range dirNames(t, repoDir) {
		if strings.HasSuffix(n, "F") {
			out = append(out, n)
		}
	}
	return out
}

// dirNames returns the sorted entry names of dir.
func dirNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("readdir %s: %v", dir, err)
	}
	out := make([]string, len(entries))
	for i, e := range entries {
		out[i] = e.Name()
	}
	return out
}
