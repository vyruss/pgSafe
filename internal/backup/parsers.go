package backup

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strconv"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/vyruss/pgsafe/internal/manifest"
	"github.com/vyruss/pgsafe/internal/storage"
	"github.com/vyruss/pgsafe/internal/wal/archive"
)

// parseBackupLabel extracts the START WAL LOCATION and START TIMELINE fields
// from a PG-emitted backup_label. The format is documented at
// https://www.postgresql.org/docs/18/continuous-archiving.html (paragraph
// "The contents of the backup_label file"); we parse only the fields the
// caller actually needs.
func parseBackupLabel(text string) (manifest.LSN, uint32, error) {
	mLSN := regexp.MustCompile(`(?m)^START WAL LOCATION:\s+([0-9A-Fa-f]+/[0-9A-Fa-f]+)`)
	mTLI := regexp.MustCompile(`(?m)^START TIMELINE:\s+(\d+)`)

	lsnMatch := mLSN.FindStringSubmatch(text)
	if lsnMatch == nil {
		return 0, 0, errors.New("parseBackupLabel: missing START WAL LOCATION")
	}
	tliMatch := mTLI.FindStringSubmatch(text)
	if tliMatch == nil {
		return 0, 0, errors.New("parseBackupLabel: missing START TIMELINE")
	}

	lsn, err := manifest.ParseLSN(lsnMatch[1])
	if err != nil {
		return 0, 0, fmt.Errorf("parseBackupLabel: %w", err)
	}
	tli, err := strconv.ParseUint(tliMatch[1], 10, 32)
	if err != nil {
		return 0, 0, fmt.Errorf("parseBackupLabel: timeline: %w", err)
	}
	return lsn, uint32(tli), nil //nolint:gosec // strconv guarantees uint32 fit
}

// switchAndCurrentLSN forces a WAL switch on a primary, then reads the
// current insert LSN. The switched-out segment is now complete and is being
// archived by archive_command — that's the segment WaitForWAL is waiting for.
//
// On a standby SELECT pg_switch_wal() errors; only backs up from a
// primary so that's not a concern (hardening for standby).
func switchAndCurrentLSN(ctx context.Context, pool *pgxpool.Pool) (manifest.LSN, error) {
	if pool == nil {
		return 0, errors.New("switchAndCurrentLSN: pool is required")
	}
	var switchLSN string
	if err := pool.QueryRow(ctx, `SELECT pg_switch_wal()::text`).Scan(&switchLSN); err != nil {
		return 0, fmt.Errorf("pg_switch_wal: %w", err)
	}
	// pg_switch_wal returns the LSN of the segment switch boundary. The next
	// reads of pg_current_wal_insert_lsn give the post-switch position; we
	// use the switch LSN itself as our stop LSN since that's where the
	// segment we care about ends.
	lsn, err := manifest.ParseLSN(switchLSN)
	if err != nil {
		return 0, fmt.Errorf("parse switch LSN %q: %w", switchLSN, err)
	}
	return lsn, nil
}

// walSegmentRecords returns the Storage-Metadata.json record of each
// named bracket segment. The archive stores segments compressed and
// encrypted, and a backup holds no private key, so the SHA-256 comes from
// the archived key's name (it is of the segment as PostgreSQL wrote it)
// and the size is the cluster's segment size: PostgreSQL archives only
// whole segments. FindSegment resolves the key, whose suffix is unknown
// here.
func walSegmentRecords(ctx context.Context, b storage.Backend, timeline uint32, names []string, segSize int64) ([]manifest.WALSegmentRecord, error) {
	out := make([]manifest.WALSegmentRecord, 0, len(names))
	for _, n := range names {
		key, found, err := archive.FindSegment(ctx, b, timeline, n)
		if err != nil {
			return nil, fmt.Errorf("walSegmentRecords: %w", err)
		}
		if !found {
			return nil, fmt.Errorf("walSegmentRecords: %s not found in storage", n)
		}
		info, ok := archive.ParseKey(key)
		if !ok {
			return nil, fmt.Errorf("walSegmentRecords: %s is not an archived WAL key", key)
		}
		out = append(out, manifest.WALSegmentRecord{Name: n, Size: segSize, SHA256: info.SHA256})
	}
	return out, nil
}
