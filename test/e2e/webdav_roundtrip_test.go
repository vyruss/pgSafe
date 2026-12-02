//go:build e2e

package e2e_test

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/vyruss/pgsafe/internal/pg/pgtest"
	"github.com/vyruss/pgsafe/internal/storage/cloudtest"
)

const webdavConfigTemplate = `
server: e2e
pg:
  conn_string: "%s"
  version: 18
storages:
  - type: webdav
    webdav:
      url: "%s"
      username: "%s"
      password: "%s"
compression:
  codec: zstd
  level: 3
encryption:
  recipients:
    - "%s"
log:
  format: json
  level: info
`

// TestE2EWebDAVStorage runs pgsafe against a WebDAV server (Apache httpd
// with mod_dav) through the CLI: server add, a self-contained backup,
// verify, a restore that boots to consistency and passes pg_amcheck with
// every row, and one WAL file through archive-push and archive-get. Every
// request goes through a proxy that fails every 100th distinct one before
// it reaches the server, so the backup, verify and restore succeed only by
// retrying. Each fault costs a real backoff wait, so the internal suite
// (TestWebDAVEmulatorThroughAFlakyProxy) fails every third request instead.
func TestE2EWebDAVStorage(t *testing.T) {
	pg := pgtest.StartPG18(t)
	dav := cloudtest.StartWebDAV(t)
	proxy := cloudtest.StartFlakyProxy(t, dav.URL, 100)
	bin := pgsafeBinary(t)
	ctx := context.Background()

	configPath := filepath.Join(t.TempDir(), "pgsafe.yaml")
	configBody := fmt.Sprintf(webdavConfigTemplate, pg.SuperDSN, proxy.URL+"/pgsafe", dav.Username, dav.Password, pg.AgeRecipient)
	if err := os.WriteFile(configPath, []byte(configBody), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	runPgsafe(t, bin, "server", "add", "--config", configPath)

	conn, err := pgx.Connect(ctx, pg.SuperDSN)
	if err != nil {
		t.Fatalf("pgx.Connect: %v", err)
	}
	defer func() { _ = conn.Close(ctx) }()
	for _, sql := range []string{
		`CREATE TABLE pgsafe_webdav (id int PRIMARY KEY, payload text)`,
		`INSERT INTO pgsafe_webdav SELECT i, repeat('w', 100) FROM generate_series(1, 5000) AS i`,
		`CHECKPOINT`,
	} {
		if _, err := conn.Exec(ctx, sql); err != nil {
			t.Fatalf("setup SQL %q: %v", sql, err)
		}
	}

	if stdout, _ := runPgsafe(t, bin, "backup", "--config", configPath, "--type", "full", "--standalone"); !strings.Contains(stdout, "complete") {
		t.Fatalf("backup stdout = %q; want \"complete\"", stdout)
	}
	if stdout, _ := runPgsafe(t, bin, "verify", "--config", configPath, "--identity-file", pg.AgeIdentityFile); !strings.Contains(stdout, " OK ") {
		t.Errorf("verify stdout = %q; want OK", stdout)
	}

	restoreDir := filepath.Join(t.TempDir(), "restored")
	runPgsafe(t, bin, "restore",
		"--config", configPath,
		"--target", restoreDir,
		"--identity-file", pg.AgeIdentityFile,
		"--restore-command", "/bin/false", // the restored cluster boots in a container without pgsafe
	)
	if err := bootStandaloneAndQuery(t, restoreDir, "pgsafe_webdav", "5000"); err != nil {
		t.Fatalf("boot restored cluster: %v", err)
	}
	if err := bootRestoredAndAmcheck(t, restoreDir); err != nil {
		t.Fatalf("boot restored cluster + pg_amcheck: %v", err)
	}

	const seg = "000000010000000000000042"
	body := bytes.Repeat([]byte("WAL record "), 10000)
	src := filepath.Join(t.TempDir(), seg)
	if err := os.WriteFile(src, body, 0o600); err != nil {
		t.Fatal(err)
	}
	runPgsafe(t, bin, "archive-push", "--config", configPath, src)
	dst := filepath.Join(t.TempDir(), "RECOVERYXLOG")
	runPgsafe(t, bin, "archive-get", "--config", configPath, "--identity-file", pg.AgeIdentityFile, seg, dst)
	if got, err := os.ReadFile(dst); err != nil || !bytes.Equal(got, body) {
		t.Errorf("archive-get wrote %d bytes (%v), want the %d pushed", len(got), err, len(body))
	}
	if n := proxy.Faults(); n == 0 {
		t.Error("the proxy failed no requests, so the commands did not exercise retries")
	} else {
		t.Logf("the proxy failed %d requests; every command succeeded", n)
	}
}
