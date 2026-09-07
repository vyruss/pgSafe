//go:build integration

package readbinary_test

import (
	"context"
	"errors"
	"io"
	"path"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/vyruss/pgsafe/internal/pg/conn"
	"github.com/vyruss/pgsafe/internal/pg/pgtest"
	"github.com/vyruss/pgsafe/internal/pg/readbinary"
)

func TestReadBinaryRoundTrip(t *testing.T) {
	t.Parallel()
	pg := pgtest.StartPG18(t)
	ctx := context.Background()

	pool, err := conn.Connect(ctx, pg.SuperDSN)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer pool.Close()

	// PG_VERSION is the simplest cluster file: 3 bytes ("18\n").
	r := readbinary.NewReader(pool, "PG_VERSION", 3, 0)
	got, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if string(got) != "18\n" {
		t.Errorf("PG_VERSION content = %q, want %q", got, "18\n")
	}
}

func TestReadBinaryChunkedLargeFile(t *testing.T) {
	t.Parallel()
	pg := pgtest.StartPG18(t)
	ctx := context.Background()

	pool, err := conn.Connect(ctx, pg.SuperDSN)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer pool.Close()

	// global/pg_control is exactly 8192 bytes — perfect for the chunked
	// reader with a small chunkSize.
	r := readbinary.NewReader(pool, "global/pg_control", 8192, 1024)
	got, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if len(got) != 8192 {
		t.Errorf("pg_control size = %d, want 8192", len(got))
	}
}

func TestListPGData(t *testing.T) {
	t.Parallel()
	pg := pgtest.StartPG18(t)
	ctx := context.Background()

	pool, err := conn.Connect(ctx, pg.SuperDSN)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer pool.Close()

	files, err := readbinary.ListPGData(ctx, pool)
	if err != nil {
		t.Fatalf("ListPGData: %v", err)
	}
	if len(files) < 50 {
		t.Errorf("expected at least 50 files in $PGDATA, got %d", len(files))
	}

	var sawPGVersion, sawPGControl bool
	for _, f := range files {
		if f.Path == "PG_VERSION" {
			sawPGVersion = true
		}
		if f.Path == "global/pg_control" {
			sawPGControl = true
		}
		// pg_wal must be excluded.
		if len(f.Path) >= 6 && f.Path[:6] == "pg_wal" {
			t.Errorf("pg_wal entry leaked into ListPGData: %s", f.Path)
		}
	}
	if !sawPGVersion {
		t.Errorf("PG_VERSION missing from ListPGData")
	}
	if !sawPGControl {
		t.Errorf("global/pg_control missing from ListPGData")
	}
}

// TestListPGDataMatchesPostgresExclusions plants one file of each kind
// that PostgreSQL's own base backup leaves out and asserts the walk
// leaves them out too: the contents of pg_replslot, anything named
// pgsql_tmp*, relcache init files at any depth, and postmaster.pid.
// The excluded directories themselves must still be listed so restore
// recreates them empty.
func TestListPGDataMatchesPostgresExclusions(t *testing.T) {
	t.Parallel()
	pg := pgtest.StartPG18(t)
	ctx := context.Background()

	pool, err := conn.Connect(ctx, pg.SuperDSN)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer pool.Close()

	pg.MustExec(t, `SELECT pg_create_physical_replication_slot('pgsafe_exclusion_probe')`)
	for _, rel := range []string{"base/pgsql_tmp_probe", "global/pg_internal.init.probe"} {
		pg.MustExec(t, `DO $$ BEGIN EXECUTE format('COPY (SELECT 1) TO %L', `+
			`current_setting('data_directory') || '/`+rel+`'); END $$`)
	}

	files, err := readbinary.ListPGData(ctx, pool)
	if err != nil {
		t.Fatalf("ListPGData: %v", err)
	}
	for _, f := range files {
		base := path.Base(f.Path)
		switch {
		case strings.HasPrefix(f.Path, "pg_replslot/"),
			strings.HasPrefix(base, "pgsql_tmp"),
			strings.HasPrefix(base, "pg_internal.init"),
			base == "postmaster.pid":
			t.Errorf("PostgreSQL excludes %s from a base backup; ListPGData listed it", f.Path)
		}
	}

	dirs, err := readbinary.ListPGDataDirs(ctx, pool)
	if err != nil {
		t.Fatalf("ListPGDataDirs: %v", err)
	}
	if !slices.Contains(dirs, "pg_replslot") {
		t.Errorf("pg_replslot must stay in the directory list so restore recreates it; got %v", dirs)
	}
	if slices.Contains(dirs, "pg_replslot/pgsafe_exclusion_probe") {
		t.Errorf("pg_replslot contents must not be listed; got %v", dirs)
	}
}

// relationGone drops a table and checkpoints until PostgreSQL has
// unlinked its main-fork file, returning the data-directory-relative
// path of that file.
func relationGone(t *testing.T, pg *pgtest.PG, pool interface {
	QueryRow(context.Context, string, ...any) pgxRow
}, table string) string {
	t.Helper()
	ctx := context.Background()
	var rel string
	if err := pool.QueryRow(ctx, `SELECT pg_relation_filepath($1::regclass)`, table).Scan(&rel); err != nil {
		t.Fatalf("pg_relation_filepath: %v", err)
	}
	pg.MustExec(t, `DROP TABLE `+table)
	for i := 0; i < 5; i++ {
		pg.MustExec(t, `CHECKPOINT`)
		var exists bool
		if err := pool.QueryRow(ctx, `SELECT pg_stat_file(current_setting('data_directory') || '/' || $1, true) IS NOT NULL`, rel).Scan(&exists); err != nil {
			t.Fatalf("pg_stat_file: %v", err)
		}
		if !exists {
			return rel
		}
	}
	t.Fatalf("precondition: %s still exists after DROP TABLE and five checkpoints", rel)
	return ""
}

// TestReaderPrimeDetectsVanishedFile: Prime must report ErrVanished for
// a listed file that PostgreSQL has since removed, and must be a no-op
// for a file that still exists, whether or not it is empty.
func TestReaderPrimeDetectsVanishedFile(t *testing.T) {
	t.Parallel()
	pg := pgtest.StartPG18(t)
	ctx := context.Background()

	pool, err := conn.Connect(ctx, pg.SuperDSN)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer pool.Close()

	pg.MustExec(t, `CREATE TABLE prime_probe (id int)`)
	pg.MustExec(t, `INSERT INTO prime_probe SELECT generate_series(1, 1000)`)
	pg.MustExec(t, `CHECKPOINT`)
	gone := relationGone(t, pg, poolRows{pool}, "prime_probe")

	if err := readbinary.NewReader(pool, gone, 8192, 0).Prime(ctx); !errors.Is(err, readbinary.ErrVanished) {
		t.Errorf("Prime(%s) = %v, want ErrVanished", gone, err)
	}
	if err := readbinary.NewReader(pool, "missing/zero-size-file", 0, 0).Prime(ctx); !errors.Is(err, readbinary.ErrVanished) {
		t.Errorf("Prime(missing zero-size) = %v, want ErrVanished", err)
	}

	r := readbinary.NewReader(pool, "PG_VERSION", 3, 0)
	if err := r.Prime(ctx); err != nil {
		t.Fatalf("Prime(PG_VERSION): %v", err)
	}
	if got, err := io.ReadAll(r); err != nil || string(got) != "18\n" {
		t.Errorf("read after Prime = %q, %v; want \"18\\n\"", got, err)
	}

	pg.MustExec(t, `DO $$ BEGIN EXECUTE format('COPY (SELECT 1 WHERE false) TO %L', `+
		`current_setting('data_directory') || '/pgsafe_empty_probe'); END $$`)
	if err := readbinary.NewReader(pool, "pgsafe_empty_probe", 0, 0).Prime(ctx); err != nil {
		t.Errorf("Prime(empty existing file) = %v, want nil", err)
	}
}

// pgxRow is the one method of pgx.Row relationGone needs.
type pgxRow interface{ Scan(dest ...any) error }

// poolRows adapts *pgxpool.Pool to the narrow interface relationGone takes.
type poolRows struct{ pool *pgxpool.Pool }

func (p poolRows) QueryRow(ctx context.Context, sql string, args ...any) pgxRow {
	return p.pool.QueryRow(ctx, sql, args...)
}
