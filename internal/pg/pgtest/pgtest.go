// Package pgtest provides a test-only helper that spins up a PostgreSQL
// container (via testcontainers-go) configured with the prerequisites locked
// : wal_level=replica,
// archive_mode=on, a backup user with REPLICATION + pg_read_server_files,
// and an archive_command that runs the real `pgsafe archive-push` into a
// host-mounted directory. summarize_wal is enabled on PG 17+ (where it
// exists) for incremental-backup testing.
//
// Tests under //go:build integration call StartPG(t, version) — or the
// compatibility shim StartPG18(t) — and receive a DSN, the host path of
// the WAL archive directory and the age key that decrypts it.
package pgtest

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"filippo.io/age"
	"github.com/jackc/pgx/v5"
	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
)

// SupportedVersions lists every PG major-version that pgSafe targets. The
// E2E matrix iterates over this slice; CI gates fail if any cell breaks.
var SupportedVersions = []int{13, 14, 15, 16, 17, 18}

// PG is a running PostgreSQL test instance with the cluster prerequisites
// applied for whichever version was requested.
type PG struct {
	// Version is the PG major version (13..18).
	Version int

	// DSN authenticates as the pgsafe backup user (REPLICATION attribute).
	DSN string

	// SuperDSN authenticates as the test superuser; for setup queries only.
	SuperDSN string

	// WALArchive is the host path the cluster's archive_command writes to:
	// the wal/ directory of a pgSafe POSIX storage, holding WAL compressed
	// with zstd and encrypted to AgeRecipient.
	WALArchive string

	// AgeRecipient is the public key archive-push encrypts WAL to, and
	// AgeIdentityFile the host path of the identity file that decrypts it.
	// Tests that restore through the archive pass AgeIdentityFile to
	// restore and archive-get, and can encrypt their backups to
	// AgeRecipient so one identity file restores both.
	AgeRecipient    string
	AgeIdentityFile string

	// container is the underlying testcontainers handle, exposed via Exec.
	// Tests use this to run PG-version-matched binaries (pg_basebackup,
	// pg_verifybackup) inside the same image that produced the data — avoids
	// requiring N PG-client installs on the test host.
	container testcontainers.Container
}

// StartPG launches a fresh postgres:<version> container with all
// pgSafe-required prerequisites applied. The container terminates when the
// test ends (t.Cleanup). version must be one of SupportedVersions.
func StartPG(t *testing.T, version int) *PG {
	t.Helper()
	return StartPGFromWALFile(t, version, "")
}

// StartPGFromWALFile is StartPG with the new cluster moved to walFile (a
// 24-character WAL file name) by pg_resetwal -l before it first accepts
// connections. Tests use it to run at WAL positions, such as above
// 1/00000000, that a fresh cluster would need gigabytes of WAL to reach.
// An empty walFile leaves the cluster where initdb started it.
func StartPGFromWALFile(t *testing.T, version int, walFile string) *PG {
	t.Helper()
	if !isSupportedVersion(version) {
		t.Fatalf("StartPG: unsupported version %d (want one of %v)", version, SupportedVersions)
	}
	pg, c, err := createContainer(context.Background(), version, t.TempDir(), walFile)
	if err != nil {
		t.Fatalf("StartPG (PG %d): %v", version, err)
	}
	t.Cleanup(func() {
		_ = c.Terminate(context.Background())
	})
	return pg
}

// createContainer is the shared container-bring-up logic used by both
// StartPG (unpooled, lifetime tied to t.Cleanup) and StartPGPooled (in
// pool.go, lifetime tied to the package-level pool). Returns the *PG plus
// the container handle so the caller can manage its lifetime.
//
// hostDir is the temp directory the host-side WAL-archive bind-mount and
// HBA-init script live in; callers pass t.TempDir() (unpooled) or a
// package-managed directory (pooled). walFile is StartPGFromWALFile's.
func createContainer(ctx context.Context, version int, hostDir, walFile string) (*PG, *postgres.PostgresContainer, error) {
	walArchive := filepath.Join(hostDir, "wal-archive")
	if err := os.MkdirAll(walArchive, 0o777); err != nil { //nolint:gosec // container postgres user writes here
		return nil, nil, fmt.Errorf("mkdir wal-archive: %w", err)
	}
	if err := os.Chmod(walArchive, 0o777); err != nil { //nolint:gosec
		return nil, nil, fmt.Errorf("chmod wal-archive: %w", err)
	}

	// archive_command runs the real archive-push against a POSIX storage
	// whose wal/ is the WALArchive bind-mount.
	ap, err := NewArchivePush(hostDir, version, "/var/lib/pgsafe-repo")
	if err != nil {
		return nil, nil, err
	}

	hbaScript := filepath.Join(hostDir, "00-pgsafe-replication-hba.sh")
	hbaScriptContent := "#!/bin/sh\nset -e\n" +
		"echo 'host replication all all trust' >> \"$PGDATA/pg_hba.conf\"\n" +
		"echo 'host all all all trust' >> \"$PGDATA/pg_hba.conf\"\n"
	if err := os.WriteFile(hbaScript, []byte(hbaScriptContent), 0o755); err != nil { //nolint:gosec
		return nil, nil, fmt.Errorf("write hba script: %w", err)
	}
	binds := append([]string{
		walArchive + ":/var/lib/pgsafe-repo/wal:rw",
		hbaScript + ":/docker-entrypoint-initdb.d/00-pgsafe-replication-hba.sh:ro",
	}, ap.Binds()...)
	readyLogs := 2 // the entrypoint's temporary server, then the real one
	if walFile != "" {
		// pg_resetwal needs the cluster stopped. The entrypoint sources a
		// non-executable init script, which can then call its own
		// temporary-server functions around pg_resetwal.
		walScript := filepath.Join(hostDir, "01-pgsafe-wal-start.sh")
		walScriptContent := "docker_temp_server_stop\n" +
			"pg_resetwal -l " + walFile + " \"$PGDATA\"\n" +
			"docker_temp_server_start postgres\n"
		if err := os.WriteFile(walScript, []byte(walScriptContent), 0o644); err != nil { //nolint:gosec // read by the container's postgres user
			return nil, nil, fmt.Errorf("write wal-start script: %w", err)
		}
		binds = append(binds, walScript+":/docker-entrypoint-initdb.d/01-pgsafe-wal-start.sh:ro")
		readyLogs = 3
	}

	// summarize_wal is a PG 17+ GUC; setting it on older versions errors with
	// "unrecognized configuration parameter".
	pgArgs := []string{
		"postgres",
		"-c", "wal_level=replica",
		"-c", "archive_mode=on",
		"-c", "archive_command=" + ap.Command,
	}
	if version >= 17 {
		pgArgs = append(pgArgs, "-c", "summarize_wal=on")
	}

	image := "postgres:" + strconv.Itoa(version)
	c, err := postgres.Run(ctx, image,
		postgres.WithDatabase("postgres"),
		postgres.WithUsername("postgres"),
		postgres.WithPassword("postgres"),
		testcontainers.WithEnv(map[string]string{
			"POSTGRES_INITDB_ARGS": "--encoding=UTF8 --locale=C",
		}),
		testcontainers.WithHostConfigModifier(func(hc *container.HostConfig) {
			hc.Binds = append(hc.Binds, binds...)
		}),
		testcontainers.WithCmd(pgArgs...),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(readyLogs).
				WithStartupTimeout(60*time.Second),
		),
	)
	if err != nil {
		return nil, nil, fmt.Errorf("postgres.Run: %w", err)
	}

	superDSN, err := c.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		_ = c.Terminate(ctx)
		return nil, nil, fmt.Errorf("ConnectionString: %w", err)
	}

	// Create the backup user. pg_read_server_files is a predefined role in PG 11+.
	conn, err := pgx.Connect(ctx, superDSN)
	if err != nil {
		_ = c.Terminate(ctx)
		return nil, nil, fmt.Errorf("connect super: %w", err)
	}
	defer func() { _ = conn.Close(ctx) }()

	for _, s := range []string{
		`CREATE USER pgsafe WITH PASSWORD 'pgsafe' REPLICATION LOGIN`,
		`GRANT pg_read_server_files TO pgsafe`,
	} {
		if _, err := conn.Exec(ctx, s); err != nil &&
			!strings.Contains(err.Error(), "already exists") {
			_ = c.Terminate(ctx)
			return nil, nil, fmt.Errorf("setup: %s: %w", s, err)
		}
	}

	backupDSN := strings.Replace(superDSN, "postgres:postgres@", "pgsafe:pgsafe@", 1)

	return &PG{
		Version:         version,
		DSN:             backupDSN,
		SuperDSN:        superDSN,
		WALArchive:      walArchive,
		AgeRecipient:    ap.Recipient,
		AgeIdentityFile: ap.IdentityFile,
		container:       c,
	}, c, nil
}

// ArchivePush is what a test container needs to archive WAL with the real
// `pgsafe archive-push`: a pgsafe binary built for the container, a config
// whose POSIX storage holds the archive, and the age key it encrypts to.
type ArchivePush struct {
	// Binary and Config are host paths; Binds mounts them where Command
	// expects them.
	Binary string
	Config string

	// Command is the archive_command. archive-push runs as the container's
	// postgres user and creates owner-only files, so the command then
	// opens up the storage's wal/ for the test process, which reads and
	// prunes it from the host as another user.
	Command string

	// Recipient is the public key archive-push encrypts to, and
	// IdentityFile the host path of the identity file that decrypts it.
	Recipient    string
	IdentityFile string
}

// NewArchivePush builds pgsafe for the container's platform into hostDir,
// generates an age key there and writes a config for PG version whose POSIX
// storage is at storageRoot inside the container. archive-push never
// connects to PostgreSQL, but the config schema requires a connection
// string.
func NewArchivePush(hostDir string, version int, storageRoot string) (ArchivePush, error) {
	id, err := age.GenerateX25519Identity()
	if err != nil {
		return ArchivePush{}, fmt.Errorf("generate age key: %w", err)
	}
	ap := ArchivePush{
		Binary:       filepath.Join(hostDir, "pgsafe"),
		Config:       filepath.Join(hostDir, "pgsafe-archive.yaml"),
		Command:      "/usr/local/bin/pgsafe --config /etc/pgsafe-archive.yaml archive-push %p && { chmod -R a+rwX " + storageRoot + "/wal 2>/dev/null; true; }",
		Recipient:    id.Recipient().String(),
		IdentityFile: filepath.Join(hostDir, "age.key"),
	}
	if err := os.WriteFile(ap.IdentityFile, []byte(id.String()+"\n"), 0o600); err != nil {
		return ArchivePush{}, fmt.Errorf("write age key: %w", err)
	}
	_, self, _, _ := runtime.Caller(0)
	build := exec.Command("go", "build", "-ldflags=-s -w", "-o", ap.Binary, "./cmd/pgsafe") //nolint:gosec // output path is the fixture's own temp directory
	build.Dir = filepath.Join(filepath.Dir(self), "..", "..", "..")
	build.Env = append(os.Environ(), "GOOS=linux", "GOARCH="+runtime.GOARCH, "CGO_ENABLED=0")
	if out, err := build.CombinedOutput(); err != nil {
		return ArchivePush{}, fmt.Errorf("build pgsafe for the container: %w\n%s", err, out)
	}
	yaml := fmt.Sprintf(`server: pgtest
pg:
  conn_string: "host=/var/run/postgresql user=postgres dbname=postgres"
  version: %d
storages:
  - type: posix
    path: %s
compression:
  codec: zstd
encryption:
  recipients:
    - %q
`, version, storageRoot, ap.Recipient)
	if err := os.WriteFile(ap.Config, []byte(yaml), 0o644); err != nil { //nolint:gosec // read by the container's postgres user
		return ArchivePush{}, fmt.Errorf("write archive config: %w", err)
	}
	return ap, nil
}

// Binds returns the bind mounts that put Binary and Config where Command
// expects them.
func (ap ArchivePush) Binds() []string {
	return []string{
		ap.Binary + ":/usr/local/bin/pgsafe:ro",
		ap.Config + ":/etc/pgsafe-archive.yaml:ro",
	}
}

// StartPG18 is a compatibility shim. Identical to StartPG(t, 18).
// Existing tests that expect specifically PG 18 keep using this name; the
// matrix uses StartPG(t, version).
func StartPG18(t *testing.T) *PG {
	t.Helper()
	return StartPG(t, 18)
}

// MustExec runs a single SQL statement against the superuser connection,
// failing the test on error. Convenience for setup-time DDL.
func (p *PG) MustExec(t *testing.T, sql string) {
	t.Helper()
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, p.SuperDSN)
	if err != nil {
		t.Fatalf("MustExec connect: %v", err)
	}
	defer func() { _ = conn.Close(ctx) }()
	if _, err := conn.Exec(ctx, sql); err != nil {
		t.Fatalf("MustExec %q: %v", trim(sql), err)
	}
}

func isSupportedVersion(v int) bool {
	for _, s := range SupportedVersions {
		if v == s {
			return true
		}
	}
	return false
}

func trim(s string) string {
	if len(s) <= 80 {
		return s
	}
	return fmt.Sprintf("%s... (%d chars)", s[:80], len(s))
}
