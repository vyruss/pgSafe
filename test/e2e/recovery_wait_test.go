//go:build e2e

package e2e_test

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestWaitRecoveryDoneWaitsForPromotion holds a cluster in standby mode,
// where it already answers read-only queries, and checks that
// waitRecoveryDone returns only after the cluster is promoted.
func TestWaitRecoveryDoneWaitsForPromotion(t *testing.T) {
	if _, err := exec.LookPath("docker"); err != nil {
		t.Skip("docker not on PATH")
	}
	script := filepath.Join(t.TempDir(), "standby.sh")
	if err := os.WriteFile(script, []byte("#!/bin/sh\ntouch \"$PGDATA/standby.signal\"\n"), 0o755); err != nil { //nolint:gosec // the container's postgres user must read and run it
		t.Fatal(err)
	}
	name := fmt.Sprintf("pgsafe-standby-%d-%d", os.Getpid(), time.Now().UnixNano())
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", name).Run() })
	if out, err := exec.Command("docker", "run", "-d", "--name", name,
		"-e", "POSTGRES_HOST_AUTH_METHOD=trust",
		"-v", script+":/docker-entrypoint-initdb.d/standby.sh:ro",
		"postgres:18").CombinedOutput(); err != nil {
		t.Fatalf("docker run: %v\n%s", err, out)
	}
	psql := func(sql string) (string, error) {
		out, err := exec.Command("docker", "exec", name, "psql", "-U", "postgres", "-tA", "-c", sql).CombinedOutput()
		return strings.TrimSpace(string(out)), err
	}
	for i := 0; ; i++ {
		if out, err := psql("SELECT pg_is_in_recovery()"); err == nil && out == "t" {
			break
		}
		if i == 30 {
			t.Fatal("cluster did not start as a hot standby in 30s")
		}
		time.Sleep(time.Second)
	}
	if err := waitRecoveryDone(name, 3*time.Second); err == nil {
		t.Fatal("waitRecoveryDone returned while the cluster was a hot standby")
	}
	if out, err := psql("SELECT pg_promote()"); err != nil || out != "t" {
		t.Fatalf("pg_promote = %q, %v", out, err)
	}
	if err := waitRecoveryDone(name, 30*time.Second); err != nil {
		t.Fatal(err)
	}
	if out, err := psql("CREATE EXTENSION amcheck"); err != nil {
		t.Fatalf("CREATE EXTENSION after waitRecoveryDone: %v\n%s", err, out)
	}
}
