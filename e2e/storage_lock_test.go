package e2e

import (
	"context"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestDataDirectoryOwnership(t *testing.T) {
	c := newCluster(t, 1)
	p := c.leader()
	c.put("k0", "v0")

	// Different listeners must not let a second process open the same WAL.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, binary, "--node-id", p.id, "--join",
		"--data-dir", filepath.Join(p.dir, "data"),
		"--raft-addr", "127.0.0.1:0", "--http-addr", "127.0.0.1:0")
	out, err := cmd.CombinedOutput()
	if err == nil || ctx.Err() != nil || !strings.Contains(string(out), "lock data directory") {
		t.Fatalf("second process should fail to lock the data directory: %v\n%s", err, out)
	}

	// An abrupt exit must release ownership without manual lock-file removal.
	c.kill(p)
	c.start(p)
	c.verify("k", 1)
}
