// Package archive is pgSafe's native asynchronous WAL archive. PG's
// archive_command shells out to `pgsafe archive-push %p`; PG's
// restore_command shells out to `pgsafe archive-get %f %p`. The exact
// CLI shape lives in cmd/pgsafe/archive.go; this package owns the
// storage-side Push/Get/Probe primitives and the Invariant #7
// idempotency story.
//
// Storage layout for archived WAL:
//
//	<storage-root>/wal/<timeline>/<file>-<sha256-hex>.<codec>
//
// <file> is the name PostgreSQL passes to archive_command. The stored
// bytes go through the same pipeline as every backup file: compressed
// with <codec>, then age-encrypted to the configured recipients, so
// reading them back (archive-get, restore) needs an identity. The
// SHA-256 is of the file as PostgreSQL wrote it. That keeps the key the
// same for the same source bytes whatever the codec, and lets Get check
// what it decrypted. Two same-named files with different source bytes
// end up under two separate keys, and an idempotent retry of the same
// bytes finds its own key.
//
// Invariant #7 — "async WAL push idempotency under concurrent retry":
//
//	Push(seg) lists wal/<tli>/<seg>-* via storage.ListPrefix.
//	  - No match → write to <seg>-<srcHash>.<codec>. Done.
//	  - A match with the same source SHA-256 → idempotent no-op, also
//	    when it was stored with another codec.
//	  - A match with a different SHA-256 → ErrSegmentMismatch. Operator
//	    must investigate (real archive corruption: same segment name,
//	    different source bytes — split brain or PG bug).
//	  - Multiple matches → ErrSegmentMismatch (the last write would have
//	    been non-deterministic).
package archive

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"

	"filippo.io/age"
	"github.com/vyruss/pgsafe/internal/filter"
	"github.com/vyruss/pgsafe/internal/filter/compression"
	"github.com/vyruss/pgsafe/internal/storage"
)

// ErrSegmentMismatch is returned by Push when the destination already holds
// a segment with the requested name but different bytes. This is a
// loud-failure case — the operator must investigate; it usually means
// archive corruption (someone replaced a segment) or a bug in pgSafe.
var ErrSegmentMismatch = errors.New("wal/archive: existing segment differs from source")

// SegmentDir returns the storage-relative directory that holds all
// suffix-encoded variants of a given segment: "wal/<TLI>/".
func SegmentDir(timeline uint32) string {
	return fmt.Sprintf("wal/%08X", timeline)
}

// SegmentKey returns the storage-relative key for one archived WAL file:
// "wal/<TLI>/<name>-<srcHash hex>.<codec>", where srcHash is the SHA-256
// of the file as PostgreSQL wrote it and codec compressed the stored bytes.
func SegmentKey(timeline uint32, segmentName string, srcHash [32]byte, codec string) string {
	return fmt.Sprintf("%s/%s-%s.%s", SegmentDir(timeline), segmentName, hex.EncodeToString(srcHash[:]), codec)
}

// SegmentKeyPrefix returns the unsuffixed prefix of a segment's storage
// key: "wal/<TLI>/<seg>-". Used by the WAL probe + WAL-wait to find a
// segment by name without knowing its source-SHA suffix.
func SegmentKeyPrefix(timeline uint32, segmentName string) string {
	return fmt.Sprintf("%s/%s-", SegmentDir(timeline), segmentName)
}

// KeyInfo is what the name of an archived WAL object records.
type KeyInfo struct {
	Name   string   // the file name PostgreSQL passed to archive_command
	SHA256 [32]byte // of the file as PostgreSQL wrote it
	Codec  string   // compression codec of the stored bytes
}

// ParseKey reads the KeyInfo from an archived WAL key or its basename,
// "<name>-<sha256-hex>.<codec>". ok is false when the name is not one of
// the forms PostgreSQL archives (a segment, or a .partial, .backup or
// .history file) or the codec is unknown, which keeps in-flight
// ".<rand>.tmp" keys out of a restore.
func ParseKey(key string) (KeyInfo, bool) {
	base := path.Base(key)
	dot := strings.LastIndexByte(base, '.')
	if dot < 0 {
		return KeyInfo{}, false
	}
	codec := base[dot+1:]
	if _, err := compression.Get(codec); err != nil {
		return KeyInfo{}, false
	}
	rest := base[:dot]
	i := len(rest) - (1 + 64)
	if i < 1 || rest[i] != '-' || !IsArchivableFile(rest[:i]) {
		return KeyInfo{}, false
	}
	sum, err := hex.DecodeString(rest[i+1:])
	if err != nil {
		return KeyInfo{}, false
	}
	info := KeyInfo{Name: rest[:i], Codec: codec}
	copy(info.SHA256[:], sum)
	return info, true
}

// FindSegment returns the full storage key for the named segment by
// listing the keys that start with its SegmentKeyPrefix. The boolean is false
// (with no error) when no segment with that name is in the storage
// yet. Multiple matches are reported as ErrSegmentMismatch — that
// would mean the same source segment landed at two different SHA
// suffixes, which can only be archive corruption or a pgsafe bug.
func FindSegment(ctx context.Context, b storage.Backend, timeline uint32, segmentName string) (string, bool, error) {
	prefix := SegmentKeyPrefix(timeline, segmentName)
	infos, err := storage.ListPrefix(ctx, b, prefix)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", false, nil
		}
		return "", false, fmt.Errorf("wal/archive: list %s: %w", prefix, err)
	}
	var matches []string
	for _, fi := range infos {
		if !strings.HasSuffix(fi.Path, ".tmp") {
			// Exclude in-flight `.<rand>.tmp` keys from the match set
			// so a concurrent push doesn't masquerade as a finished
			// segment.
			matches = append(matches, fi.Path)
		}
	}
	switch len(matches) {
	case 0:
		return "", false, nil
	case 1:
		return matches[0], true, nil
	default:
		return "", false, fmt.Errorf("%w: %d copies of %s in storage: %v",
			ErrSegmentMismatch, len(matches), segmentName, matches)
	}
}

// Push compresses and encrypts the WAL file at sourcePath with opts (the
// same codec, level and recipients as backup files) and stores it in b
// under SegmentKey. timeline is the PG timeline ID the file belongs to
// (decoded from the filename's first 8 hex chars by the caller). Returns
// nil on success, including the idempotent no-op where the same source
// bytes are already stored, whatever codec stored them.
//
// The key's SHA-256 is of the bytes PG handed us via %p — the same scheme
// pgbackrest uses (with SHA-1 instead). A re-archive of the same file name
// with different bytes (split-brain primary, archive corruption) is
// refused with ErrSegmentMismatch.
func Push(ctx context.Context, b storage.Backend, timeline uint32, sourcePath string, opts filter.Options) error {
	chain, err := filter.NewChain(opts)
	if err != nil {
		return fmt.Errorf("wal/archive: %w", err)
	}
	segName := filepath.Base(sourcePath)

	// Hash the source first — the source SHA is the suffix of the
	// destination key.
	srcHash, err := hashFile(sourcePath)
	if err != nil {
		return fmt.Errorf("wal/archive: hash source %s: %w", sourcePath, err)
	}
	key := SegmentKey(timeline, segName, srcHash, opts.Codec)

	// Idempotent fast-path: same source SHA already in the storage.
	if _, statErr := b.Stat(ctx, key); statErr == nil {
		return nil
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return fmt.Errorf("wal/archive: stat %s: %w", key, statErr)
	}

	// The file may already be stored under another codec, or another
	// worker may have committed the same source bytes between the Stat
	// above and now: either is idempotent. A match with a different
	// source SHA means the file name was already archived with different
	// bytes — real archive corruption (split-brain primary, etc.).
	if other, found, err := FindSegment(ctx, b, timeline, segName); err != nil {
		return err
	} else if found {
		if info, ok := ParseKey(other); ok && info.SHA256 == srcHash {
			return nil
		}
		return fmt.Errorf("%w: %s already in storage at %s with different source SHA",
			ErrSegmentMismatch, segName, other)
	}

	// Fresh upload. Per-call random tmp suffix so concurrent pushers
	// can't collide on the same `.tmp` key — each one's Put lands in
	// its own staging file and they race fairly for the Commit. With
	// the SHA-suffix scheme any race winner holds the same source
	// bytes as the loser, so a Commit collision is also a clean
	// idempotent success.
	var rnd [8]byte
	if _, err := rand.Read(rnd[:]); err != nil {
		return fmt.Errorf("wal/archive: rand: %w", err)
	}
	tmpKey := fmt.Sprintf("%s.%s.tmp", key, hex.EncodeToString(rnd[:]))
	if err := streamFileTo(ctx, b, chain, sourcePath, tmpKey); err != nil {
		// Best-effort: drop any partial blob the failed Put may have
		// finalized on the backend (some cloud SDKs commit on Close
		// even from a mid-stream error path). No-op for POSIX.
		_ = b.Delete(ctx, tmpKey)
		return err
	}
	commitErr := b.Commit(ctx, tmpKey, key)
	if commitErr == nil {
		return nil
	}
	// Concurrent pusher already promoted the same source bytes to the
	// final key, so this is idempotent success. Clean up our now-orphan
	// tmp.
	if errors.Is(commitErr, os.ErrExist) {
		_ = b.Delete(ctx, tmpKey)
		return nil
	}
	// Non-os.ErrExist Commit failure: also try to delete our tmp so we
	// don't leave a one-shot orphan behind on a cloud backend.
	if delErr := b.Delete(ctx, tmpKey); delErr != nil && !errors.Is(delErr, os.ErrNotExist) {
		_ = delErr
	}
	return fmt.Errorf("wal/archive: Commit %s → %s: %w", tmpKey, key, commitErr)
}

// streamFileTo streams sourcePath through chain into key. Closing the
// chain's writer closes the storage writer, which is the durability point.
func streamFileTo(ctx context.Context, b storage.Backend, chain *filter.Chain, sourcePath, key string) error {
	src, err := os.Open(sourcePath) //nolint:gosec // operator-supplied path by design (PG passes %p)
	if err != nil {
		return fmt.Errorf("wal/archive: open %s: %w", sourcePath, err)
	}
	defer func() { _ = src.Close() }()
	sink, err := b.Put(ctx, key)
	if err != nil {
		return fmt.Errorf("wal/archive: Put %s: %w", key, err)
	}
	wc, _, err := chain.Wrap(sink)
	if err != nil {
		_ = sink.Close()
		return fmt.Errorf("wal/archive: wrap %s: %w", key, err)
	}
	if _, err := io.Copy(wc, src); err != nil {
		_ = wc.Close()
		return fmt.Errorf("wal/archive: copy %s → %s: %w", sourcePath, key, err)
	}
	if err := wc.Close(); err != nil {
		return fmt.Errorf("wal/archive: close %s: %w", key, err)
	}
	return nil
}

// hashFile returns the SHA-256 of the file at path. Streaming, no full
// file read into memory.
func hashFile(path string) ([32]byte, error) {
	var sum [32]byte
	f, err := os.Open(path) //nolint:gosec
	if err != nil {
		return sum, err
	}
	defer func() { _ = f.Close() }()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return sum, err
	}
	copy(sum[:], h.Sum(nil))
	return sum, nil
}

// Get writes one archived WAL file to destPath for PG's restore_command
// (`pgsafe archive-get %f %p`). The key's SHA suffix is unknown at restore
// time, so FindSegment finds it by the file's name; GetKey does the rest.
func Get(ctx context.Context, b storage.Backend, timeline uint32, segmentName, destPath string, identities []age.Identity) error {
	key, found, err := FindSegment(ctx, b, timeline, segmentName)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("wal/archive: Get %s/%s: %w", SegmentDir(timeline), segmentName, os.ErrNotExist)
	}
	return GetKey(ctx, b, key, destPath, identities)
}

// GetKey writes the WAL file stored at key to destPath, decrypted with
// identities and decompressed with the codec its name records. It
// returns an error, and removes destPath, when the result's SHA-256 is
// not the one in the key, so recovery never replays a file that is not
// the one PostgreSQL archived under that name. No fsync: PG fsyncs after
// replay.
func GetKey(ctx context.Context, b storage.Backend, key, destPath string, identities []age.Identity) error {
	info, ok := ParseKey(key)
	if !ok {
		return fmt.Errorf("wal/archive: %s is not an archived WAL key", key)
	}
	rc, err := b.Get(ctx, key)
	if err != nil {
		return fmt.Errorf("wal/archive: Get %s: %w", key, err)
	}
	defer func() { _ = rc.Close() }()
	plain, res, err := filter.Unwrap(info.Codec, rc, identities)
	if err != nil {
		return fmt.Errorf("wal/archive: %s: %w", key, err)
	}
	defer func() { _ = plain.Close() }()

	if err := os.MkdirAll(filepath.Dir(destPath), 0o700); err != nil {
		return fmt.Errorf("wal/archive: mkdir for %s: %w", destPath, err)
	}
	dst, err := os.Create(destPath) //nolint:gosec // dest is operator-supplied (PG passes %p)
	if err != nil {
		return fmt.Errorf("wal/archive: create %s: %w", destPath, err)
	}
	_, err = io.Copy(dst, plain)
	if closeErr := dst.Close(); err == nil {
		err = closeErr
	}
	if err == nil && res.SHA256 != info.SHA256 {
		err = fmt.Errorf("content SHA-256 %x does not match the key", res.SHA256)
	}
	if err != nil {
		_ = os.Remove(destPath)
		return fmt.Errorf("wal/archive: %s → %s: %w", key, destPath, err)
	}
	return nil
}

// IsSegmentName reports whether s looks like a PG WAL segment file name
// (24 hex chars, no extension). Strictly the bare-segment form; for the
// permissive "any file PG ships via archive_command" check use
// IsArchivableFile.
func IsSegmentName(s string) bool {
	s = path.Base(s)
	if len(s) != 24 {
		return false
	}
	return isHex(s)
}

// IsArchivableFile reports whether name is one of the four file forms
// PG hands to archive_command via %p:
//
//   - "<24-hex>"                           — bare WAL segment
//   - "<24-hex>.<8-hex>.backup"            — pg_backup_stop label marker
//   - "<24-hex>.partial"                   — end-of-recovery partial segment
//   - "<8-hex>.history"                    — timeline history file
//
// archive-push must accept all four; rejecting any non-segment form is
// a foot-gun (PG retries the same archive_command forever and blocks
// the archiver). pgbackrest accepts the same set
// (src/info/archive.c:archiveValidateExtension).
func IsArchivableFile(name string) bool {
	name = path.Base(name)
	if IsSegmentName(name) {
		return true
	}
	switch {
	case len(name) == 24+1+8+len(".backup") && name[24] == '.' && name[33] == '.' &&
		strings.HasSuffix(name, ".backup") &&
		isHex(name[:24]) && isHex(name[25:33]):
		return true
	case len(name) == 24+len(".partial") && strings.HasSuffix(name, ".partial") &&
		isHex(name[:24]):
		return true
	case len(name) == 8+len(".history") && strings.HasSuffix(name, ".history") &&
		isHex(name[:8]):
		return true
	}
	return false
}

func isHex(s string) bool {
	for _, c := range s {
		if !strings.ContainsRune("0123456789ABCDEFabcdef", c) {
			return false
		}
	}
	return true
}

// TimelineFromSegment extracts the timeline ID from any archivable
// file's leading hex prefix. Bare segments, .backup markers, and
// .partial files share the 8-hex-char timeline at offset 0; .history
// files have an 8-hex-char timeline of their own at offset 0.
func TimelineFromSegment(seg string) (uint32, error) {
	seg = path.Base(seg)
	if !IsArchivableFile(seg) {
		return 0, fmt.Errorf("wal/archive: %q is not a PG archive file", seg)
	}
	var tli uint32
	if _, err := fmt.Sscanf(seg[:8], "%08X", &tli); err != nil {
		return 0, fmt.Errorf("wal/archive: parse timeline from %q: %w", seg, err)
	}
	return tli, nil
}
