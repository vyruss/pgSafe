//go:build e2e

package e2e_test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"filippo.io/age"
	"github.com/jackc/pgx/v5"

	"github.com/vyruss/pgsafe/internal/pg/pgtest"
)

// TestE2ETimelineSwitchRestore proves a restore follows a promotion.
// A backup is taken on timeline 1; recovering it into a second cluster
// promotes that cluster to timeline 2, and it archives into the same
// storage; rows written there exist only in timeline-2 WAL. Restoring
// the timeline-1 backup again must fetch 00000002.history and the
// timeline-2 segments through restore_command and reach those rows.
func TestE2ETimelineSwitchRestore(t *testing.T) {
	if _, err := exec.LookPath("docker"); err != nil {
		t.Skip("docker not on PATH")
	}
	pg := pgtest.StartPG18(t)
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
	// The storage's wal/ is the directory the fixture cluster's
	// archive_command writes to, so the caller and both restored
	// clusters share one archive.
	if err := os.Symlink(pg.WALArchive, filepath.Join(repoDir, "wal")); err != nil {
		t.Fatalf("symlink wal: %v", err)
	}
	configPath := filepath.Join(cfgDir, "pgsafe.yaml")
	configBody := fmt.Sprintf(e2eConfigTemplate, pg.SuperDSN, repoDir, id.Recipient().String())
	if err := os.WriteFile(configPath, []byte(configBody), 0o600); err != nil {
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
	mustExec(t, conn, `CREATE TABLE tl_rows (id int PRIMARY KEY, payload text)`)
	mustExec(t, conn, `INSERT INTO tl_rows SELECT i, repeat('a', 64) FROM generate_series(1, 200) AS i`)
	mustExec(t, conn, `CHECKPOINT`)

	runPgsafe(t, bin, "backup", "--config", configPath, "--type", "full")

	// Rows after the backup, still on timeline 1.
	mustExec(t, conn, `INSERT INTO tl_rows SELECT i, repeat('b', 64) FROM generate_series(201, 400) AS i`)
	waitArchived(t, func(sql string) string {
		var out string
		if err := conn.QueryRow(ctx, sql).Scan(&out); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		return out
	})

	linuxBin := buildLinuxPgsafe(t)
	innerCfgPath := filepath.Join(t.TempDir(), "pgsafe-config.yaml")
	if err := os.WriteFile(innerCfgPath, []byte(rewriteStoragePath(configBody, "/storage")), 0o644); err != nil { //nolint:gosec
		t.Fatalf("write inner config: %v", err)
	}
	const inContainerRestore = "/pgsafe archive-get --config /pgsafe-config.yaml %f %p"

	// First restore: recovers to the end of timeline 1, promotes to
	// timeline 2, and archives timeline-2 WAL into the shared storage.
	promotedDir := filepath.Join(t.TempDir(), "promoted")
	runPgsafe(t, bin, "restore",
		"--config", configPath,
		"--target", promotedDir,
		"--identity-file", identityPath,
		"--restore-command", inContainerRestore,
	)
	promoted := startRestoredCluster(t, promotedDir, repoDir, pg.WALArchive, linuxBin, innerCfgPath, "rw",
		"-c", "archive_mode=on",
		"-c", "archive_command=/pgsafe archive-push %p --config /pgsafe-config.yaml")
	if got := promoted.psql(t, `SELECT count(*) FROM tl_rows`); got != "400" {
		t.Fatalf("promoted cluster has %s rows, want 400", got)
	}
	if got := promoted.psql(t, `SELECT timeline_id FROM pg_control_checkpoint()`); got != "2" {
		t.Fatalf("promoted cluster is on timeline %s, want 2", got)
	}
	promoted.psql(t, `INSERT INTO tl_rows SELECT i, repeat('c', 64) FROM generate_series(401, 600) AS i`)
	waitArchived(t, func(sql string) string { return promoted.psql(t, sql) })
	if entries, _ := filepath.Glob(filepath.Join(pg.WALArchive, "00000002", "00000002.history-*")); len(entries) == 0 {
		t.Fatalf("00000002.history was not archived by the promoted cluster")
	}
	promoted.stop()

	// Second restore of the same timeline-1 backup: must follow the
	// switch and see the rows written on timeline 2.
	archivedTL1, _ := filepath.Glob(filepath.Join(pg.WALArchive, "00000001", "*"))
	followerDir := filepath.Join(t.TempDir(), "follower")
	runPgsafe(t, bin, "restore",
		"--config", configPath,
		"--target", followerDir,
		"--identity-file", identityPath,
		"--restore-command", inContainerRestore,
	)
	staged, err := os.ReadDir(filepath.Join(followerDir, "pg_wal"))
	if err != nil {
		t.Fatal(err)
	}
	if len(staged) == 0 || len(staged) >= len(archivedTL1) {
		t.Errorf("pg_wal holds %d entries after restore; want only the bracket, fewer than the %d archived timeline-1 files", len(staged), len(archivedTL1))
	}
	follower := startRestoredCluster(t, followerDir, repoDir, pg.WALArchive, linuxBin, innerCfgPath, "ro")
	defer follower.stop()
	if got := follower.psql(t, `SELECT count(*) FROM tl_rows`); got != "600" {
		t.Errorf("follower has %s rows, want 600 (the last 200 exist only in timeline-2 WAL)", got)
	}
	if got := follower.psql(t, `SELECT timeline_id FROM pg_control_checkpoint()`); got != "3" {
		t.Errorf("follower is on timeline %s, want 3 (recovered through timeline 2, then promoted)", got)
	}
}

func mustExec(t *testing.T, conn *pgx.Conn, sql string) {
	t.Helper()
	if _, err := conn.Exec(context.Background(), sql); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

// waitArchived switches WAL and polls pg_stat_archiver until the
// segment that held the preceding writes has been archived.
func waitArchived(t *testing.T, query func(sql string) string) {
	t.Helper()
	seg := query(`SELECT pg_walfile_name(pg_switch_wal())`)
	for i := 0; i < 60; i++ {
		if last := query(`SELECT coalesce(last_archived_wal, '') FROM pg_stat_archiver`); last >= seg {
			return
		}
		time.Sleep(time.Second)
	}
	t.Fatalf("segment %s was not archived within 60s", seg)
}

// buildLinuxPgsafe cross-compiles pgsafe for the postgres:18 container.
func buildLinuxPgsafe(t *testing.T) string {
	t.Helper()
	linuxBin := filepath.Join(t.TempDir(), "pgsafe")
	build := exec.Command("go", "build", "-o", linuxBin, "../../cmd/pgsafe")
	build.Env = append([]string{"GOOS=linux", "GOARCH=amd64", "CGO_ENABLED=0"}, os.Environ()...)
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build linux pgsafe: %v\n%s", err, out)
	}
	return linuxBin
}

type restoredCluster struct{ name string }

// startRestoredCluster boots a restored data directory in a postgres:18
// container with the shared storage, the WAL archive, the cross-compiled
// pgsafe binary and its config mounted, so restore_command and
// archive_command can run inside.
func startRestoredCluster(t *testing.T, dataDir, repoDir, walArchive, linuxBin, innerCfg, storageMode string, pgArgs ...string) *restoredCluster {
	t.Helper()
	c := &restoredCluster{name: fmt.Sprintf("pgsafe-tl-%d-%d", os.Getpid(), time.Now().UnixNano())}
	args := []string{"run", "-d", "--name", c.name,
		"--user", fmt.Sprintf("%d:%d", os.Getuid(), os.Getgid()),
		"-e", "PGDATA=/data",
		"-v", dataDir + ":/data:rw",
		"-v", repoDir + ":/storage:" + storageMode,
		"-v", walArchive + ":/storage/wal:" + storageMode,
		"-v", linuxBin + ":/pgsafe:ro",
		"-v", innerCfg + ":/pgsafe-config.yaml:ro",
		"postgres:18", "postgres", "-D", "/data"}
	args = append(args, pgArgs...)
	if out, err := exec.Command("docker", args...).CombinedOutput(); err != nil {
		t.Fatalf("docker run: %v\n%s", err, out)
	}
	t.Cleanup(c.stop)
	for i := 0; i < 90; i++ {
		out, err := exec.Command("docker", "exec", c.name, "psql", "-U", "postgres", "-d", "postgres", "-tA",
			"-c", "SELECT NOT pg_is_in_recovery()").CombinedOutput()
		if err == nil && strings.TrimSpace(string(out)) == "t" {
			return c
		}
		time.Sleep(time.Second)
	}
	logs, _ := exec.Command("docker", "logs", c.name).CombinedOutput()
	t.Fatalf("restored cluster %s did not finish recovery in 90s\n%s", c.name, logs)
	return nil
}

func (c *restoredCluster) psql(t *testing.T, sql string) string {
	t.Helper()
	out, err := exec.Command("docker", "exec", c.name, "psql", "-U", "postgres", "-d", "postgres", "-tA", "-c", sql).CombinedOutput()
	if err != nil {
		t.Fatalf("psql %q: %v\n%s", sql, err, out)
	}
	return strings.TrimSpace(string(out))
}

func (c *restoredCluster) stop() {
	_ = exec.Command("docker", "rm", "-f", c.name).Run()
}
