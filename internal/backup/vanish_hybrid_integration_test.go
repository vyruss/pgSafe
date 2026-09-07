//go:build integration_hybrid

package backup

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"filippo.io/age"

	"github.com/vyruss/pgsafe/internal/config"
	"github.com/vyruss/pgsafe/internal/filter"
	"github.com/vyruss/pgsafe/internal/filter/pagechecksum"
	"github.com/vyruss/pgsafe/internal/pg"
	"github.com/vyruss/pgsafe/internal/pg/conn"
	"github.com/vyruss/pgsafe/internal/storage/posix"
	"github.com/vyruss/pgsafe/internal/transport/sshtest"
)

// sshRun runs a command as the SSH user inside the sshtest container and
// reports whether it exited 0.
func sshRun(topo *sshtest.Topology, argv ...string) bool {
	args := append([]string{}, topo.SSHExtraArgs()...)
	args = append(args, topo.SSHTarget())
	args = append(args, argv...)
	return exec.Command("ssh", args...).Run() == nil
}

// sshInContainer runs a command as the postgres user, who owns the
// storage tree the worker wrote.
func sshInContainer(topo *sshtest.Topology, argv ...string) bool {
	return sshRun(topo, append([]string{"sudo", "-u", "postgres"}, argv...)...)
}

// TestWorkerSkipsVanishedFile drops a table between the PGDATA listing
// and the worker's file reads. The backup must succeed, the manifest must
// not name the vanished relation file, and storage must hold no object
// for it. Same contract as the remote-parallel test, over the RPC path.
func TestWorkerSkipsVanishedFile(t *testing.T) {
	if _, err := exec.LookPath("ssh"); err != nil {
		t.Skip("/usr/bin/ssh not on PATH")
	}
	topo := sshtest.StartPG18WithSSH(t)
	ctx := context.Background()

	binPath := filepath.Join(t.TempDir(), "pgsafe")
	build := exec.Command("go", "build", "-o", binPath, "../../cmd/pgsafe")
	build.Env = append([]string{"GOOS=linux", "GOARCH=amd64", "CGO_ENABLED=0"}, os.Environ()...)
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build pgsafe: %v\n%s", err, out)
	}
	const remoteBin = "/tmp/pgsafe-vanish"
	scp := []string{"-P", sshPort(topo), "-i", topo.SSHKeyPath,
		"-o", "UserKnownHostsFile=" + topo.SSHKnownHosts, "-o", "StrictHostKeyChecking=yes", "-o", "BatchMode=yes",
		binPath, topo.SSHTarget() + ":" + remoteBin}
	if out, err := exec.Command("scp", scp...).CombinedOutput(); err != nil {
		t.Fatalf("scp: %v\n%s", err, out)
	}
	if !sshRun(topo, "chmod", "0755", remoteBin) {
		t.Fatalf("chmod %s in container failed", remoteBin)
	}

	pool, err := conn.Connect(ctx, topo.SuperDSN)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer pool.Close()
	for _, sql := range []string{
		`CREATE TABLE w_vanish (id int)`,
		`INSERT INTO w_vanish SELECT generate_series(1, 1000)`,
		`CHECKPOINT`,
	} {
		if _, err := pool.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	var rel string
	if err := pool.QueryRow(ctx, `SELECT pg_relation_filepath('w_vanish')`).Scan(&rel); err != nil {
		t.Fatalf("pg_relation_filepath: %v", err)
	}

	cluster, err := pg.Open(ctx, topo.SuperDSN)
	if err != nil {
		t.Fatalf("pg.Open: %v", err)
	}
	defer cluster.Close()
	hostBackend, err := posix.New(posix.Options{Root: topo.HostStoragePath})
	if err != nil {
		t.Fatalf("posix.New: %v", err)
	}
	if err := hostBackend.Open(ctx); err != nil {
		t.Fatalf("Open: %v", err)
	}
	id, _ := age.GenerateX25519Identity()
	chain, err := filter.NewChain(filter.Options{Codec: "gzip", Recipients: []age.Recipient{id.Recipient()}})
	if err != nil {
		t.Fatalf("filter.NewChain: %v", err)
	}
	defer func() {
		_ = sshInContainer(topo, "chmod", "-R", "0777", topo.ContainerStoragePath)
	}()

	res, err := Run(ctx, Options{
		Cluster:     cluster,
		Backend:     hostBackend,
		Filter:      chain,
		Pool:        pool,
		Mode:        ModeWorker,
		Server:      "demo",
		Label:       "pgsafe-vanish-test",
		WALTimeout:  60 * time.Second,
		Recipients:  []string{id.Recipient().String()},
		Compression: "gzip:0",
		Now:         time.Now,
		Worker: WorkerOptions{
			Pool:                 pool,
			PGVersion:            topo.Version,
			SSHTarget:            topo.SSHTarget(),
			SSHExtraArgs:         topo.SSHExtraArgs(),
			RemoteCommand:        []string{"sudo", "-u", "postgres", "-E", remoteBin, "worker", "stdio"},
			Storage:              config.StorageConfig{Type: "posix", Path: topo.ContainerStoragePath},
			PageChecksumMode:     pagechecksum.ModeOff,
			WorkerWritesDirectly: true,
			afterList: func() {
				if _, err := pool.Exec(ctx, `DROP TABLE w_vanish`); err != nil {
					t.Fatalf("drop: %v", err)
				}
				for i := 0; i < 5; i++ {
					if _, err := pool.Exec(ctx, `CHECKPOINT`); err != nil {
						t.Fatalf("checkpoint: %v", err)
					}
					var exists bool
					if err := pool.QueryRow(ctx, `SELECT pg_stat_file(current_setting('data_directory') || '/' || $1, true) IS NOT NULL`, rel).Scan(&exists); err != nil {
						t.Fatalf("pg_stat_file: %v", err)
					}
					if !exists {
						return
					}
				}
				t.Fatalf("precondition: %s still present after DROP TABLE and five checkpoints", rel)
			},
		},
	})
	if err != nil {
		t.Fatalf("backup.Run with a vanished file: %v", err)
	}

	backupDir := topo.ContainerStoragePath + "/" + res.BackupID
	if sshInContainer(topo, "test", "-e", backupDir+"/"+rel) {
		t.Errorf("storage holds an object for vanished file %s", rel)
	}
	if sshInContainer(topo, "grep", "-q", `"`+rel+`"`, backupDir+"/backup_manifest") {
		t.Errorf("manifest still lists vanished file %s", rel)
	}
	if !sshInContainer(topo, "test", "-f", backupDir+"/backup_manifest") {
		t.Errorf("backup_manifest missing; the backup did not complete")
	}
}

func sshPort(topo *sshtest.Topology) string {
	for i, a := range topo.SSHExtraArgs() {
		if a == "-p" && i+1 < len(topo.SSHExtraArgs()) {
			return topo.SSHExtraArgs()[i+1]
		}
	}
	return "22"
}
