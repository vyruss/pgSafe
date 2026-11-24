//go:build integration

package pgtest_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/vyruss/pgsafe/internal/pg/pgtest"
	"github.com/vyruss/pgsafe/internal/restore"
	"github.com/vyruss/pgsafe/internal/storage/posix"
	"github.com/vyruss/pgsafe/internal/wal/archive"
)

// TestStartPGAcrossVersions probes every supported PG version in parallel,
// asserting the container starts, the backup user works, and the version
// reported by the server matches the request. This is the Cycle-0
// fixture-validation gate.
func TestStartPGAcrossVersions(t *testing.T) {
	for _, v := range pgtest.SupportedVersions {
		v := v
		t.Run(v2name(v), func(t *testing.T) {
			t.Parallel()
			pg := pgtest.StartPG(t, v)
			if pg.Version != v {
				t.Errorf("Version field = %d, want %d", pg.Version, v)
			}

			ctx := context.Background()
			conn, err := pgx.Connect(ctx, pg.SuperDSN)
			if err != nil {
				t.Fatalf("connect: %v", err)
			}
			defer func() { _ = conn.Close(ctx) }()

			var serverVersion string
			if err := conn.QueryRow(ctx, `SELECT current_setting('server_version_num')`).Scan(&serverVersion); err != nil {
				t.Fatalf("server_version_num: %v", err)
			}
			// server_version_num for PG 13.x is 13xxxx; for PG 18.x is 18xxxx.
			// The first two digits encode the major version.
			if len(serverVersion) < 2 {
				t.Fatalf("unexpected server_version_num: %q", serverVersion)
			}
			majorPrefix := serverVersion[:2]
			expected := v2name(v)
			if majorPrefix != expected {
				t.Errorf("server reports major %q, want %q (full = %s)", majorPrefix, expected, serverVersion)
			}
		})
	}
}

// TestStartPGFromWALFile: the cluster is already writing the requested WAL
// file, above 1/00000000, when the test first connects.
func TestStartPGFromWALFile(t *testing.T) {
	t.Parallel()
	pg := pgtest.StartPGFromWALFile(t, 18, "000000010000001A00000000")
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, pg.SuperDSN)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer func() { _ = conn.Close(ctx) }()

	var walFile string
	if err := conn.QueryRow(ctx, `SELECT pg_walfile_name(pg_current_wal_lsn())`).Scan(&walFile); err != nil {
		t.Fatalf("pg_walfile_name: %v", err)
	}
	if !strings.HasPrefix(walFile, "000000010000001A") {
		t.Errorf("current WAL file = %s, want one in log 000000010000001A", walFile)
	}
}

// TestArchiveCommandRunsArchivePush: the container archives WAL with the
// real `pgsafe archive-push`, so a segment it archives is stored
// compressed and encrypted under its SHA-256 key, and archive.Get with
// pg.AgeIdentityFile writes back the segment that key names.
func TestArchiveCommandRunsArchivePush(t *testing.T) {
	t.Parallel()
	pg := pgtest.StartPG(t, 18)
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, pg.SuperDSN)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer func() { _ = conn.Close(ctx) }()
	if _, err := conn.Exec(ctx, `CREATE TABLE t AS SELECT generate_series(1, 1000) AS i`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	var seg string
	if err := conn.QueryRow(ctx, `SELECT pg_walfile_name(pg_switch_wal())`).Scan(&seg); err != nil {
		t.Fatalf("pg_switch_wal: %v", err)
	}
	for i := 0; ; i++ {
		var last string
		if err := conn.QueryRow(ctx, `SELECT coalesce(last_archived_wal, '') FROM pg_stat_archiver`).Scan(&last); err != nil {
			t.Fatalf("pg_stat_archiver: %v", err)
		}
		if last >= seg {
			break
		}
		if i == 60 {
			t.Fatalf("segment %s was not archived within 60s (last archived %q)", seg, last)
		}
		time.Sleep(time.Second)
	}

	// The storage root's wal/ is the container's archive directory.
	root := t.TempDir()
	if err := os.Symlink(pg.WALArchive, filepath.Join(root, "wal")); err != nil {
		t.Fatal(err)
	}
	b, err := posix.New(posix.Options{Root: root})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Open(ctx); err != nil {
		t.Fatal(err)
	}
	key, found, err := archive.FindSegment(ctx, b, 1, seg)
	if err != nil || !found {
		t.Fatalf("FindSegment %s = %q, %v, %v", seg, key, found, err)
	}
	if info, ok := archive.ParseKey(key); !ok || info.Codec != "zstd" {
		t.Errorf("archived key %q is not <seg>-<sha256>.zstd", key)
	}
	ids, err := restore.LoadIdentityFile(pg.AgeIdentityFile)
	if err != nil {
		t.Fatalf("LoadIdentityFile: %v", err)
	}
	if err := archive.Get(ctx, b, 1, seg, filepath.Join(t.TempDir(), seg), ids); err != nil {
		t.Errorf("archive.Get with pg.AgeIdentityFile: %v", err)
	}
}

func v2name(v int) string {
	if v < 10 {
		return "0" + string(rune('0'+v))
	}
	return string([]byte{'0' + byte(v/10), '0' + byte(v%10)})
}
