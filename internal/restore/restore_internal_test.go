package restore

import (
	"context"
	"crypto/sha256"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/vyruss/pgsafe/internal/manifest"
	"github.com/vyruss/pgsafe/internal/storage/posix"
	"github.com/vyruss/pgsafe/internal/wal/archive"
)

const (
	testBackupID = "20260101T000000F"
	seg6         = "000000020000000000000006"
	seg7         = "000000020000000000000007"
	seg8         = "000000020000000000000008"
	history2     = "00000002.history"
)

// seedWALStorage returns a POSIX backend holding a manifest for
// testBackupID, three archived segments, a history file and one
// in-flight .tmp key, plus the sidecar record naming seg7 as the
// backup's only bracket segment.
func seedWALStorage(t *testing.T) (*posix.Backend, []manifest.WALSegmentRecord) {
	t.Helper()
	root := t.TempDir()
	b, err := posix.New(posix.Options{Root: root})
	if err != nil {
		t.Fatalf("posix.New: %v", err)
	}
	if err := b.Open(context.Background()); err != nil {
		t.Fatalf("Open: %v", err)
	}
	put := func(key string, body []byte) {
		t.Helper()
		full := filepath.Join(root, filepath.FromSlash(key))
		if err := os.MkdirAll(filepath.Dir(full), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, body, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	put(testBackupID+"/backup_manifest", []byte("{}"))
	for _, name := range []string{seg6, seg7, seg8, history2} {
		put(archive.SegmentKey(2, name, sha256.Sum256([]byte(name))), []byte(name))
	}
	put(archive.SegmentKey(2, seg8, sha256.Sum256([]byte("inflight")))+".0011223344556677.tmp", []byte("inflight"))
	return b, []manifest.WALSegmentRecord{{Name: seg7, Size: int64(len(seg7)), SHA256: sha256.Sum256([]byte(seg7))}}
}

func pgWALNames(t *testing.T, target string) []string {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(target, "pg_wal"))
	if err != nil {
		t.Fatal(err)
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

func autoConf(t *testing.T, target string) string {
	t.Helper()
	body, err := os.ReadFile(filepath.Join(target, "postgresql.auto.conf"))
	if err != nil {
		t.Fatal(err)
	}
	return string(body)
}

// TestFinishRestoreWithoutRestoreCommandStagesWholeArchive: a target
// that cannot fetch WAL on demand gets every archived file, history
// files included (recovery reads <TLI>.history from pg_wal to follow a
// timeline switch), and the /bin/false sentinel. In-flight .tmp keys
// stay out.
func TestFinishRestoreWithoutRestoreCommandStagesWholeArchive(t *testing.T) {
	t.Parallel()
	b, bracket := seedWALStorage(t)
	target := filepath.Join(t.TempDir(), "pgdata")
	if err := os.MkdirAll(target, 0o700); err != nil {
		t.Fatal(err)
	}
	n, err := finishRestore(context.Background(), Options{Backend: b, Target: target}, testBackupID, bracket)
	if err != nil {
		t.Fatalf("finishRestore: %v", err)
	}
	if n != 4 {
		t.Errorf("staged %d WAL files, want 4 (three segments + history)", n)
	}
	if got := strings.Join(pgWALNames(t, target), ","); got != history2+","+seg6+","+seg7+","+seg8 {
		t.Errorf("pg_wal = %s", got)
	}
	if conf := autoConf(t, target); !strings.Contains(conf, "restore_command = '"+NoRestoreCommand+"'") {
		t.Errorf("postgresql.auto.conf lacks the no-fetch sentinel: %q", conf)
	}
}

// TestFinishRestoreWithRestoreCommandStagesBracketOnly: when PostgreSQL
// can fetch WAL through restore_command, restore pre-stages only the
// backup's own bracket segments from the sidecar and leaves the rest of
// the archive where it is.
func TestFinishRestoreWithRestoreCommandStagesBracketOnly(t *testing.T) {
	t.Parallel()
	b, bracket := seedWALStorage(t)
	target := filepath.Join(t.TempDir(), "pgdata")
	if err := os.MkdirAll(target, 0o700); err != nil {
		t.Fatal(err)
	}
	const cmd = "/opt/pgsafe archive-get --config /etc/pgsafe.yaml %f %p"
	n, err := finishRestore(context.Background(), Options{Backend: b, Target: target, RestoreCommand: cmd}, testBackupID, bracket)
	if err != nil {
		t.Fatalf("finishRestore: %v", err)
	}
	if n != 1 {
		t.Errorf("staged %d WAL files, want 1 (the bracket segment)", n)
	}
	if got := strings.Join(pgWALNames(t, target), ","); got != seg7 {
		t.Errorf("pg_wal = %s, want only %s", got, seg7)
	}
	if conf := autoConf(t, target); !strings.Contains(conf, "restore_command = '"+cmd+"'") {
		t.Errorf("postgresql.auto.conf lacks the operator's restore_command: %q", conf)
	}
}
