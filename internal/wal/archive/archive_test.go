package archive_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	"filippo.io/age"
	"github.com/vyruss/pgsafe/internal/filter"
	"github.com/vyruss/pgsafe/internal/storage"
	"github.com/vyruss/pgsafe/internal/storage/posix"
	"github.com/vyruss/pgsafe/internal/wal/archive"
)

const seg1 = "000000010000000000000005"

// fakeWAL writes a 16 KiB file resembling a WAL segment (in size only) at
// the given path. Returns the path. A real PG WAL segment is 16 MiB; the
// archive logic doesn't care about contents or size.
// fakeWAL writes a small file at the given path. Real WAL segments are
// 16 MiB, but archive Push/Get only care about path naming and bytes; tests
// stay fast by using small bodies. The `name` parameter is here to support
// tests that need multiple segments (e.g. concurrent push tests in
// test/faults pass different names).
//
//nolint:unparam // name varies in test/faults; lint sees only this package
func fakeWAL(t *testing.T, dir, name string, body []byte) string {
	t.Helper()
	full := filepath.Join(dir, name)
	if err := os.WriteFile(full, body, 0o600); err != nil {
		t.Fatalf("write %s: %v", full, err)
	}
	return full
}

func newPOSIXBackend(t *testing.T) *posix.Backend {
	t.Helper()
	root := t.TempDir()
	b, err := posix.New(posix.Options{Root: root})
	if err != nil {
		t.Fatalf("posix.New: %v", err)
	}
	if err := b.Open(context.Background()); err != nil {
		t.Fatalf("Open: %v", err)
	}
	return b
}

// testFilter returns the options archive-push builds from its config, with
// zstd and a fresh age key, and the identity that decrypts what they produce.
func testFilter(t *testing.T) (filter.Options, []age.Identity) {
	t.Helper()
	id, err := age.GenerateX25519Identity()
	if err != nil {
		t.Fatalf("GenerateX25519Identity: %v", err)
	}
	return filter.Options{Codec: "zstd", Recipients: []age.Recipient{id.Recipient()}}, []age.Identity{id}
}

// readStored returns the bytes stored at key.
func readStored(t *testing.T, b storage.Backend, key string) []byte {
	t.Helper()
	rc, err := b.Get(context.Background(), key)
	if err != nil {
		t.Fatalf("Get %s: %v", key, err)
	}
	defer func() { _ = rc.Close() }()
	data, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("read %s: %v", key, err)
	}
	return data
}

// TestPushStoresTheSegmentCompressedAndEncrypted: the stored object is an
// age file far smaller than a compressible source, holds none of its
// plaintext, and is named after the source's SHA-256 and the codec.
func TestPushStoresTheSegmentCompressedAndEncrypted(t *testing.T) {
	t.Parallel()
	b := newPOSIXBackend(t)
	opts, _ := testFilter(t)
	body := bytes.Repeat([]byte("WAL record "), 100000)
	src := fakeWAL(t, t.TempDir(), seg1, body)

	if err := archive.Push(context.Background(), b, 1, src, opts); err != nil {
		t.Fatalf("Push: %v", err)
	}

	key, found, err := archive.FindSegment(context.Background(), b, 1, seg1)
	if err != nil || !found {
		t.Fatalf("FindSegment = %q, %v, %v; want found", key, found, err)
	}
	if want := archive.SegmentKey(1, seg1, sha256.Sum256(body), "zstd"); key != want {
		t.Errorf("key = %q, want %q", key, want)
	}
	stored := readStored(t, b, key)
	if !bytes.HasPrefix(stored, []byte("age-encryption.org/v1\n")) {
		t.Error("stored object does not start with the age header")
	}
	if bytes.Contains(stored, []byte("WAL record")) {
		t.Error("stored object contains plaintext")
	}
	if len(stored) > len(body)/10 {
		t.Errorf("stored %d bytes for a compressible %d-byte segment", len(stored), len(body))
	}
}

func TestPushIdempotentOnByteEqual(t *testing.T) {
	t.Parallel()
	b := newPOSIXBackend(t)
	opts, _ := testFilter(t)
	src := fakeWAL(t, t.TempDir(), seg1, []byte("idempotent"))

	if err := archive.Push(context.Background(), b, 1, src, opts); err != nil {
		t.Fatalf("first Push: %v", err)
	}
	// Second push of the same bytes is a no-op success.
	if err := archive.Push(context.Background(), b, 1, src, opts); err != nil {
		t.Errorf("second Push (byte-equal): want nil, got %v", err)
	}
}

// TestPushIdempotentAcrossCodecChange: after the configured codec changes,
// PostgreSQL retrying a segment that is already archived is a no-op, not
// a mismatch, because the key's SHA-256 is of the source bytes.
func TestPushIdempotentAcrossCodecChange(t *testing.T) {
	t.Parallel()
	b := newPOSIXBackend(t)
	zstdOpts, _ := testFilter(t)
	gzipOpts := zstdOpts
	gzipOpts.Codec = "gzip"
	src := fakeWAL(t, t.TempDir(), seg1, []byte("same bytes"))

	if err := archive.Push(context.Background(), b, 1, src, zstdOpts); err != nil {
		t.Fatalf("Push with zstd: %v", err)
	}
	if err := archive.Push(context.Background(), b, 1, src, gzipOpts); err != nil {
		t.Errorf("Push with gzip after zstd: want nil, got %v", err)
	}
	key, found, err := archive.FindSegment(context.Background(), b, 1, seg1)
	if err != nil || !found {
		t.Fatalf("FindSegment = %q, %v, %v; want one object", key, found, err)
	}
	if want := archive.SegmentKey(1, seg1, sha256.Sum256([]byte("same bytes")), "zstd"); key != want {
		t.Errorf("key = %q, want the first push's %q", key, want)
	}
}

func TestPushRejectsByteUnequalRetry(t *testing.T) {
	t.Parallel()
	b := newPOSIXBackend(t)
	opts, _ := testFilter(t)
	dir := t.TempDir()
	src := fakeWAL(t, dir, seg1, []byte("first"))

	if err := archive.Push(context.Background(), b, 1, src, opts); err != nil {
		t.Fatalf("first Push: %v", err)
	}
	// Rewrite the source with different bytes, same name.
	if err := os.WriteFile(src, []byte("second"), 0o600); err != nil {
		t.Fatalf("rewrite source: %v", err)
	}
	err := archive.Push(context.Background(), b, 1, src, opts)
	if !errors.Is(err, archive.ErrSegmentMismatch) {
		t.Errorf("Push of different bytes: want ErrSegmentMismatch, got %v", err)
	}
}

func TestGetRoundTrip(t *testing.T) {
	t.Parallel()
	b := newPOSIXBackend(t)
	opts, ids := testFilter(t)
	body := []byte("the quick brown fox\n")
	src := fakeWAL(t, t.TempDir(), seg1, body)
	if err := archive.Push(context.Background(), b, 1, src, opts); err != nil {
		t.Fatalf("Push: %v", err)
	}

	dst := filepath.Join(t.TempDir(), "fetched", seg1)
	if err := archive.Get(context.Background(), b, 1, seg1, dst, ids); err != nil {
		t.Fatalf("Get: %v", err)
	}
	got, err := os.ReadFile(dst)
	if err != nil {
		t.Fatalf("read fetched: %v", err)
	}
	if string(got) != string(body) {
		t.Errorf("round-trip body = %q, want %q", got, body)
	}
}

func TestGetRejectsAnotherKeysIdentity(t *testing.T) {
	t.Parallel()
	b := newPOSIXBackend(t)
	opts, _ := testFilter(t)
	_, otherIDs := testFilter(t)
	if err := archive.Push(context.Background(), b, 1, fakeWAL(t, t.TempDir(), seg1, []byte("secret")), opts); err != nil {
		t.Fatalf("Push: %v", err)
	}
	if err := archive.Get(context.Background(), b, 1, seg1, filepath.Join(t.TempDir(), seg1), otherIDs); err == nil {
		t.Fatal("Get with another key's identity: want error")
	}
}

// TestGetRejectsContentThatDoesNotMatchItsName: Get checks the decrypted
// bytes against the SHA-256 in the key, and leaves no file behind when
// they differ, so recovery never replays a segment that is not the one
// PostgreSQL archived under that name.
func TestGetRejectsContentThatDoesNotMatchItsName(t *testing.T) {
	t.Parallel()
	b := newPOSIXBackend(t)
	opts, ids := testFilter(t)
	if err := archive.Push(context.Background(), b, 1, fakeWAL(t, t.TempDir(), seg1, []byte("archived")), opts); err != nil {
		t.Fatalf("Push: %v", err)
	}
	key, _, err := archive.FindSegment(context.Background(), b, 1, seg1)
	if err != nil {
		t.Fatalf("FindSegment: %v", err)
	}
	renamed := archive.SegmentKey(1, seg1, sha256.Sum256([]byte("something else")), "zstd")
	w, err := b.Put(context.Background(), renamed)
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if _, err := w.Write(readStored(t, b, key)); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := b.Delete(context.Background(), key); err != nil {
		t.Fatalf("Delete: %v", err)
	}

	dst := filepath.Join(t.TempDir(), seg1)
	if err := archive.Get(context.Background(), b, 1, seg1, dst, ids); err == nil {
		t.Fatal("Get of content that does not match its name: want error")
	}
	if _, err := os.Stat(dst); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("Stat %s after a failed Get = %v, want not exist", dst, err)
	}
}

func TestSegmentKeyAndTimelineParse(t *testing.T) {
	t.Parallel()
	var hash [32]byte
	for i := range hash {
		hash[i] = byte(i)
	}
	got := archive.SegmentKey(1, seg1, hash, "zstd")
	want := "wal/00000001/" + seg1 + "-000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f.zstd"
	if got != want {
		t.Errorf("SegmentKey = %q, want %q", got, want)
	}
	if prefix := archive.SegmentKeyPrefix(1, seg1); prefix != "wal/00000001/"+seg1+"-" {
		t.Errorf("SegmentKeyPrefix = %q", prefix)
	}
	tli, err := archive.TimelineFromSegment(seg1)
	if err != nil {
		t.Fatalf("TimelineFromSegment: %v", err)
	}
	if tli != 1 {
		t.Errorf("timeline = %d, want 1", tli)
	}
}

// TestParseKey covers every file form PostgreSQL ships through
// archive_command, since restore stages all of them into pg_wal and
// recovery needs the .history files to follow a timeline switch.
func TestParseKey(t *testing.T) {
	t.Parallel()
	const sha = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f"
	var hash [32]byte
	for i := range hash {
		hash[i] = byte(i)
	}
	cases := []struct {
		key   string
		name  string
		codec string
		ok    bool
	}{
		{seg1 + "-" + sha + ".zstd", seg1, "zstd", true},
		{"wal/00000001/" + seg1 + "-" + sha + ".gzip", seg1, "gzip", true},
		{"00000002.history-" + sha + ".lz4", "00000002.history", "lz4", true},
		{seg1 + ".partial-" + sha + ".bzip2", seg1 + ".partial", "bzip2", true},
		{seg1 + ".00000028.backup-" + sha + ".zstd", seg1 + ".00000028.backup", "zstd", true},
		{seg1 + "-" + sha, "", "", false},
		{seg1 + "-" + sha + ".rar", "", "", false},
		{seg1, "", "", false},
		{seg1 + "-" + sha[:63] + ".zstd", "", "", false},
		{seg1 + "-" + sha + ".zstd.0011223344556677.tmp", "", "", false},
		{"nope-" + sha + ".zstd", "", "", false},
		{"-" + sha + ".zstd", "", "", false},
	}
	for _, c := range cases {
		got, ok := archive.ParseKey(c.key)
		if ok != c.ok || got.Name != c.name || got.Codec != c.codec {
			t.Errorf("ParseKey(%q) = (%+v, %v), want name %q codec %q ok %v", c.key, got, ok, c.name, c.codec, c.ok)
		}
		if ok && got.SHA256 != hash {
			t.Errorf("ParseKey(%q).SHA256 = %x, want %x", c.key, got.SHA256, hash)
		}
	}
}

func TestTimelineFromSegmentRejectsGarbage(t *testing.T) {
	t.Parallel()
	if _, err := archive.TimelineFromSegment("nope"); err == nil {
		t.Fatal("TimelineFromSegment(\"nope\"): want error")
	}
	if _, err := archive.TimelineFromSegment("ZZZZZZZZZZZZZZZZZZZZZZZZ"); err == nil {
		t.Fatal("TimelineFromSegment(non-hex): want error")
	}
}

// TestIsArchivableFile pins the four file shapes PG hands archive_command
// via %p. Earlier versions of pgsafe rejected everything but bare 24-hex
// segments — so the first time pg_backup_stop produced the .backup
// marker, archive_command kept failing and PG's archiver hung in retry.
// Test cases derived from PG documentation + an actual pg_wal/ listing
// captured during a real-cluster backup.
func TestIsArchivableFile(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		want bool
	}{
		// Bare segment (24 hex) — what PG ships during normal write.
		{"000000010000000000000003", true},
		{"0000000100000B38000000F7", true},
		// .partial — end-of-recovery partial segment.
		{"0000000100000B38000000F7.partial", true},
		// .backup — pg_backup_stop label marker.
		// Layout: <24-hex-segment>.<8-hex-offset>.backup
		{"0000000100000B38000000E1.00000028.backup", true},
		// .history — timeline history file.
		{"00000001.history", true},
		{"00000003.history", true},
		// Garbage / wrong forms.
		{"", false},
		{"nope", false},
		{"00000001000000000000000", false},                      // 23 hex
		{"000000010000000000000003abc", false},                  // 27 chars
		{"000000010000000000000003.partial.bogus", false},       // wrong suffix
		{"ZZZZZZZZZZZZZZZZZZZZZZZZ", false},                     // non-hex
		{"00000001.history.bak", false},                         // wrong suffix
		{"0000000100000B38000000E1.SHRTOFFSET.backup", false},   // .backup with non-8-hex offset
		{"0000000100000B38000000E1.00000028.backup.tmp", false}, // would clash with our .tmp
	}
	for _, c := range cases {
		got := archive.IsArchivableFile(c.name)
		if got != c.want {
			t.Errorf("IsArchivableFile(%q) = %v, want %v", c.name, got, c.want)
		}
	}
}

// TestPushAllArchiveForms drives Push for each of the four file
// shapes PG hands archive_command via %p (segment, .partial,
// .backup, .history). Earlier versions rejected everything but bare
// 24-hex segments — so the first time pg_backup_stop produced the
// .backup marker, archive_command kept failing forever. This test
// would have caught that regression at the same layer the bug
// surfaced (archive-push CLI shells out to archive.Push).
func TestPushAllArchiveForms(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
	}{
		{"000000010000000000000005"},                 // bare segment
		{"000000010000000000000005.partial"},         // partial
		{"000000010000000000000005.00000028.backup"}, // backup-stop marker
		{"00000003.history"},                         // timeline history
	}
	for _, c := range cases {
		c := c
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			b := newPOSIXBackend(t)
			opts, ids := testFilter(t)
			body := []byte("payload-for-" + c.name)
			src := fakeWAL(t, t.TempDir(), c.name, body)

			tli, err := archive.TimelineFromSegment(c.name)
			if err != nil {
				t.Fatalf("TimelineFromSegment(%q): %v", c.name, err)
			}
			if err := archive.Push(context.Background(), b, tli, src, opts); err != nil {
				t.Fatalf("Push(%q): %v", c.name, err)
			}
			dst := filepath.Join(t.TempDir(), c.name)
			if err := archive.Get(context.Background(), b, tli, c.name, dst, ids); err != nil {
				t.Fatalf("Get(%q): %v", c.name, err)
			}
			if got, err := os.ReadFile(dst); err != nil || !bytes.Equal(got, body) {
				t.Errorf("Get(%q) = %q, %v; want %q", c.name, got, err, body)
			}
		})
	}
}

// TestTimelineFromSegmentAcceptsAllArchiveForms verifies that the
// timeline parser doesn't reject .partial / .backup / .history files —
// the timeline ID is the leading 8 hex chars in all four forms.
func TestTimelineFromSegmentAcceptsAllArchiveForms(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		wantTLI uint32
	}{
		{"000000010000000000000003", 1},
		{"0000000100000B38000000F7.partial", 1},
		{"0000000100000B38000000E1.00000028.backup", 1},
		{"00000003.history", 3},
		{"FFFFFFFF.history", 0xFFFFFFFF},
	}
	for _, c := range cases {
		got, err := archive.TimelineFromSegment(c.name)
		if err != nil {
			t.Errorf("TimelineFromSegment(%q): unexpected error %v", c.name, err)
			continue
		}
		if got != c.wantTLI {
			t.Errorf("TimelineFromSegment(%q) = %d, want %d", c.name, got, c.wantTLI)
		}
	}
}

// prefixOnly is a storage.PrefixLister over another backend whose List
// fails, so a caller that lists a whole directory fails the test.
type prefixOnly struct {
	storage.Backend
	prefixes []string
}

func (p *prefixOnly) List(_ context.Context, prefix string) ([]storage.FileInfo, error) {
	return nil, fmt.Errorf("List(%q) called, want only ListPrefix", prefix)
}

func (p *prefixOnly) ListPrefix(ctx context.Context, prefix string) ([]storage.FileInfo, error) {
	p.prefixes = append(p.prefixes, prefix)
	return storage.ListPrefix(ctx, p.Backend, prefix)
}

// TestFindSegmentListsOnlyTheSegmentPrefix: on a backend that can list by
// key prefix, FindSegment asks only for the segment's own keys, so its
// cost does not grow with the number of archived segments.
func TestFindSegmentListsOnlyTheSegmentPrefix(t *testing.T) {
	t.Parallel()
	inner := newPOSIXBackend(t)
	opts, _ := testFilter(t)
	dir := t.TempDir()
	for _, name := range []string{seg1, "000000010000000000000006"} {
		if err := archive.Push(context.Background(), inner, 1, fakeWAL(t, dir, name, []byte(name)), opts); err != nil {
			t.Fatalf("Push %s: %v", name, err)
		}
	}
	b := &prefixOnly{Backend: inner}
	key, found, err := archive.FindSegment(context.Background(), b, 1, seg1)
	if err != nil || !found {
		t.Fatalf("FindSegment = %q, %v, %v; want found", key, found, err)
	}
	if want := archive.SegmentKeyPrefix(1, seg1); len(b.prefixes) != 1 || b.prefixes[0] != want {
		t.Errorf("ListPrefix called with %v, want [%s]", b.prefixes, want)
	}
}
