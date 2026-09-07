// Package readbinary streams files out of $PGDATA via PG's
// pg_read_binary_file(filename, offset, length) SQL function. Used by
// remote-parallel backup mode where pgSafe reads the cluster files via
// libpq instead of through pg_basebackup.
//
//	The backup user needs the
//
// pg_read_server_files predefined role.
package readbinary

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/jackc/pgx/v5/pgxpool"
)

// DefaultChunkSize is how many bytes each pg_read_binary_file call requests.
// 64 MiB is well below PG's 1 GiB ceiling per call and gives the network
// buffer + libpq result buffer reasonable working-set sizes.
const DefaultChunkSize = 64 * 1024 * 1024

// ErrVanished reports a listed file that no longer exists when read.
// PostgreSQL removes temporary and dropped-relation files at any time,
// and its own base backup skips such files rather than failing.
var ErrVanished = errors.New("readbinary: file vanished after listing")

// Reader streams a single PG-side file via repeated chunked SQL calls.
// Implements io.Reader.
type Reader struct {
	pool      *pgxpool.Pool
	path      string
	totalSize int64
	chunkSize int64
	offset    int64
	buf       []byte
	bufPos    int
	done      bool
}

// NewReader returns a Reader for path (server-relative — typically a path
// under $PGDATA, e.g. "global/pg_control"). totalSize must be the file's
// current size (obtained via pg_stat_file). chunkSize<=0 uses the default.
func NewReader(pool *pgxpool.Pool, path string, totalSize, chunkSize int64) *Reader {
	if chunkSize <= 0 {
		chunkSize = DefaultChunkSize
	}
	return &Reader{
		pool:      pool,
		path:      path,
		totalSize: totalSize,
		chunkSize: chunkSize,
	}
}

// Read implements io.Reader. Returns io.EOF when offset == totalSize.
func (r *Reader) Read(p []byte) (int, error) {
	if r.bufPos < len(r.buf) {
		n := copy(p, r.buf[r.bufPos:])
		r.bufPos += n
		return n, nil
	}
	if r.done {
		return 0, io.EOF
	}
	if err := r.fetchNext(context.Background()); err != nil {
		return 0, err
	}
	if len(r.buf) == 0 {
		r.done = true
		return 0, io.EOF
	}
	n := copy(p, r.buf)
	r.bufPos = n
	return n, nil
}

// Prime fetches the first chunk so a vanished file is detected before
// the caller opens a storage object for it. Reads then serve the primed
// bytes; calling Prime is optional.
func (r *Reader) Prime(ctx context.Context) error {
	want := r.chunkSize
	if r.totalSize < want {
		want = r.totalSize
	}
	missing, chunk, err := r.readChunk(ctx, 0, want)
	if err != nil {
		return err
	}
	if missing {
		return ErrVanished
	}
	r.buf, r.bufPos, r.offset = chunk, 0, int64(len(chunk))
	return nil
}

func (r *Reader) fetchNext(ctx context.Context) error {
	if r.offset >= r.totalSize {
		r.buf = nil
		r.bufPos = 0
		return nil
	}
	want := r.chunkSize
	if remaining := r.totalSize - r.offset; remaining < want {
		want = remaining
	}
	missing, chunk, err := r.readChunk(ctx, r.offset, want)
	if err != nil {
		return err
	}
	if missing {
		return ErrVanished
	}
	if len(chunk) == 0 {
		return errors.New("readbinary: unexpected empty chunk")
	}
	r.buf = chunk
	r.bufPos = 0
	r.offset += int64(len(chunk))
	return nil
}

// readChunk runs one pg_read_binary_file call. missing distinguishes a
// file that is gone (SQL NULL) from an empty read, which the bytea
// alone cannot.
func (r *Reader) readChunk(ctx context.Context, offset, length int64) (missing bool, chunk []byte, err error) {
	row := r.pool.QueryRow(ctx,
		`SELECT f IS NULL, coalesce(f, ''::bytea) FROM pg_read_binary_file($1, $2, $3, true) AS f`,
		r.path, offset, length)
	if err := row.Scan(&missing, &chunk); err != nil {
		return false, nil, fmt.Errorf("readbinary: pg_read_binary_file %s @%d len=%d: %w",
			r.path, offset, length, err)
	}
	return missing, chunk, nil
}

// Close releases the Reader's working buffer (the pool is not owned).
func (r *Reader) Close() error {
	r.buf = nil
	r.done = true
	return nil
}

// FileEntry is one PG-side file the caller wants to stream. The
// remote-parallel caller builds a slice of these via List.
type FileEntry struct {
	Path string // server-relative, e.g. "global/pg_control"
	Size int64
}

// pgDataWalk is the recursive CTE both listings share. It descends
// from data_directory and applies the exclusions of PostgreSQL's own
// base backup (src/backend/backup/basebackup.c): entries starting with
// pgsql_tmp or pg_internal.init and the fixed set of runtime files are
// dropped at every depth, while pg_wal and the directories whose
// contents PostgreSQL skips (pg_replslot, pg_stat_tmp, ...) are listed
// but not entered, so restore recreates them empty. The recurse column
// carries that decision into the next iteration. This is the one list
// that has to be hardcoded: PostgreSQL defines it, not the cluster.
const pgDataWalk = `
WITH RECURSIVE walked(path, depth, isdir, size, recurse) AS (
    SELECT ''::text, 0, true, 0::bigint, true
  UNION ALL
    SELECT
        full_path,
        walked.depth + 1,
        st.isdir,
        st.size,
        st.isdir
            AND full_path <> 'pg_wal'
            AND entry NOT IN ('pg_dynshmem', 'pg_notify', 'pg_replslot', 'pg_serial',
                              'pg_snapshots', 'pg_stat_tmp', 'pg_subtrans')
    FROM walked,
         LATERAL pg_ls_dir(
             CASE WHEN walked.path = ''
                  THEN current_setting('data_directory')
                  ELSE current_setting('data_directory') || '/' || walked.path
             END,
             true, false
         ) AS entry,
         LATERAL (SELECT
             CASE WHEN walked.path = '' THEN entry ELSE walked.path || '/' || entry END
                  AS full_path) AS p,
         LATERAL pg_stat_file(
             current_setting('data_directory') || '/' || full_path,
             true
         ) AS st
    WHERE walked.isdir
      AND walked.recurse
      AND walked.depth < 12
      AND NOT starts_with(entry, 'pgsql_tmp')
      AND NOT starts_with(entry, 'pg_internal.init')
      AND entry NOT IN ('.DS_Store', 'postgresql.auto.conf.tmp', 'current_logfiles.tmp',
                        'backup_label', 'tablespace_map', 'backup_manifest',
                        'postmaster.pid', 'postmaster.opts')
)
`

// ListPGData walks the cluster's PGDATA and returns every regular file
// that PostgreSQL's own base backup would include. WAL is left out
// because archive_command is responsible for it. Requires
// pg_read_server_files membership.
func ListPGData(ctx context.Context, pool *pgxpool.Pool) ([]FileEntry, error) {
	rows, err := pool.Query(ctx, pgDataWalk+`SELECT path, size FROM walked WHERE path <> '' AND NOT isdir`)
	if err != nil {
		return nil, fmt.Errorf("readbinary: ListPGData query: %w", err)
	}
	defer rows.Close()

	var out []FileEntry
	for rows.Next() {
		var path string
		var size int64
		if err := rows.Scan(&path, &size); err != nil {
			return nil, fmt.Errorf("readbinary: scan: %w", err)
		}
		out = append(out, FileEntry{Path: path, Size: size})
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("readbinary: rows.Err: %w", err)
	}
	return out, nil
}

// ListPGDataDirs returns every directory under PGDATA that the backup
// keeps, including the ones PostgreSQL expects to exist on startup but
// whose contents are not backed up (pg_wal, pg_replslot, pg_notify,
// ...). Restore recreates them because ListPGData yields files only, so
// parent-directory creation never covers an empty directory.
func ListPGDataDirs(ctx context.Context, pool *pgxpool.Pool) ([]string, error) {
	rows, err := pool.Query(ctx, pgDataWalk+`SELECT path FROM walked WHERE path <> '' AND isdir ORDER BY path`)
	if err != nil {
		return nil, fmt.Errorf("readbinary: ListPGDataDirs query: %w", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var p string
		if err := rows.Scan(&p); err != nil {
			return nil, fmt.Errorf("readbinary: scan dir: %w", err)
		}
		out = append(out, p)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("readbinary: dirs rows.Err: %w", err)
	}
	return out, nil
}
