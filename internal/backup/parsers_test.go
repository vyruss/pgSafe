package backup

import (
	"context"
	"crypto/sha256"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"filippo.io/age"
	"github.com/vyruss/pgsafe/internal/filter"
	"github.com/vyruss/pgsafe/internal/storage/posix"
	"github.com/vyruss/pgsafe/internal/wal/archive"
)

func TestParseBackupLabel(t *testing.T) {
	t.Parallel()
	in := `START WAL LOCATION: 0/3000028 (file 000000010000000000000003)
CHECKPOINT LOCATION: 0/3000060
BACKUP METHOD: streamed
BACKUP FROM: primary
START TIME: 2026-04-28 12:00:00 GMT
LABEL: pgsafe
START TIMELINE: 1
`
	lsn, tli, err := parseBackupLabel(in)
	if err != nil {
		t.Fatalf("parseBackupLabel: %v", err)
	}
	if got := lsn.String(); got != "0/3000028" {
		t.Errorf("LSN = %s, want 0/3000028", got)
	}
	if tli != 1 {
		t.Errorf("Timeline = %d, want 1", tli)
	}
}

func TestParseBackupLabelMissingFields(t *testing.T) {
	t.Parallel()
	cases := []string{
		"",
		"BACKUP METHOD: streamed\n",
		"START WAL LOCATION: 0/3000028 (file ...)\n",   // missing timeline
		"START TIMELINE: 1\nBACKUP METHOD: streamed\n", // missing LSN
	}
	for _, in := range cases {
		t.Run(strings.SplitN(in, "\n", 2)[0], func(t *testing.T) {
			if _, _, err := parseBackupLabel(in); err == nil {
				t.Errorf("parseBackupLabel(%q): want error", in)
			}
		})
	}
}

func TestParseBackupLabelMultipleTimelines(t *testing.T) {
	t.Parallel()
	in := `START WAL LOCATION: ABCDEF12/34567890 (file ...)
START TIMELINE: 42
`
	lsn, tli, err := parseBackupLabel(in)
	if err != nil {
		t.Fatalf("parseBackupLabel: %v", err)
	}
	if tli != 42 {
		t.Errorf("Timeline = %d, want 42", tli)
	}
	if got := lsn.String(); got != "ABCDEF12/34567890" {
		t.Errorf("LSN = %s, want ABCDEF12/34567890", got)
	}
}

// TestWALSegmentRecordsReadTheArchivedKeys: a backup holds no private key,
// so each bracket segment's record takes its SHA-256 from the archived
// key's name, which is of the segment as PostgreSQL wrote it, and its
// size from the cluster's segment size, not from the encrypted object.
func TestWALSegmentRecordsReadTheArchivedKeys(t *testing.T) {
	t.Parallel()
	b, err := posix.New(posix.Options{Root: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Open(context.Background()); err != nil {
		t.Fatal(err)
	}
	id, err := age.GenerateX25519Identity()
	if err != nil {
		t.Fatal(err)
	}
	const seg = "000000010000000000000005"
	body := []byte("segment as PostgreSQL wrote it")
	src := filepath.Join(t.TempDir(), seg)
	if err := os.WriteFile(src, body, 0o600); err != nil {
		t.Fatal(err)
	}
	opts := filter.Options{Codec: "zstd", Recipients: []age.Recipient{id.Recipient()}}
	if err := archive.Push(context.Background(), b, 1, src, opts); err != nil {
		t.Fatalf("Push: %v", err)
	}

	const segSize = 16 << 20
	recs, err := walSegmentRecords(context.Background(), b, 1, []string{seg}, segSize)
	if err != nil {
		t.Fatalf("walSegmentRecords: %v", err)
	}
	if len(recs) != 1 || recs[0].Name != seg || recs[0].SHA256 != sha256.Sum256(body) || recs[0].Size != segSize {
		t.Errorf("records = %+v, want %s with the source SHA-256 and size %d", recs, seg, segSize)
	}
	if _, err := walSegmentRecords(context.Background(), b, 1, []string{"000000010000000000000006"}, segSize); err == nil {
		t.Error("walSegmentRecords of an unarchived segment: want error")
	}
}
