package worker_test

import (
	"os"
	"path/filepath"
	"testing"

	"filippo.io/age"

	"github.com/vyruss/pgsafe/internal/transport/creds"
	"github.com/vyruss/pgsafe/internal/transport/rpc"
	"github.com/vyruss/pgsafe/internal/worker"
)

// configureWorker returns a Worker configured over an empty $PGDATA
// whose file list names one file that does not exist, in either the
// direct-write (POSIX storage under storageRoot) or caller-storage mode.
func configureWorker(t *testing.T, writesDirectly bool, storageRoot string) *worker.Worker {
	t.Helper()
	id, _ := age.GenerateX25519Identity()
	cred, err := creds.Credential{Type: creds.TypeNone}.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	w := worker.New("test", t.TempDir())
	var resp rpc.ConfigureResponse
	if err := w.Configure(&rpc.ConfigureRequest{
		BackupID:             "20260101T000000F",
		StorageType:          "posix",
		StoragePath:          storageRoot,
		Credentials:          cred,
		AgeRecipients:        []string{id.Recipient().String()},
		CompressionCodec:     "gzip",
		WorkerWritesDirectly: writesDirectly,
		Files:                []rpc.FileSpec{{Path: "base/1/16384"}},
	}, &resp); err != nil || resp.Error != "" {
		t.Fatalf("Configure: err=%v resp.Error=%q", err, resp.Error)
	}
	return w
}

// TestStreamFileReportsVanishedFile: a listed file that is gone by the
// time the worker opens it is reported, not failed, and nothing is
// written to storage for it. PostgreSQL removes dropped-relation files
// at any time and its own base backup skips them the same way.
func TestStreamFileReportsVanishedFile(t *testing.T) {
	t.Parallel()
	storageRoot := t.TempDir()
	w := configureWorker(t, true, storageRoot)
	var resp rpc.StreamFileResponse
	if err := w.StreamFile(&rpc.StreamFileRequest{Path: "base/1/16384"}, &resp); err != nil {
		t.Fatalf("StreamFile: %v", err)
	}
	if !resp.Vanished || resp.Path != "base/1/16384" {
		t.Errorf("resp = %+v, want Vanished for base/1/16384", resp)
	}
	if entries, _ := os.ReadDir(filepath.Join(storageRoot, "20260101T000000F")); len(entries) != 0 {
		t.Errorf("storage has %d entries for a vanished file, want none", len(entries))
	}
}

// TestStreamChunkReportsVanishedFile covers the caller-storage path.
func TestStreamChunkReportsVanishedFile(t *testing.T) {
	t.Parallel()
	w := configureWorker(t, false, "")
	var resp rpc.StreamChunkResponse
	if err := w.StreamChunk(&rpc.StreamChunkRequest{Path: "base/1/16384"}, &resp); err != nil {
		t.Fatalf("StreamChunk: %v", err)
	}
	if !resp.Vanished || len(resp.Body) != 0 {
		t.Errorf("resp Vanished=%v body=%d bytes, want Vanished with no body", resp.Vanished, len(resp.Body))
	}
}
