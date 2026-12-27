package main

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/soumil-kumar/raft-kv/raft"
)

func TestStartupFailureReleasesDataDirectory(t *testing.T) {
	dir := t.TempDir()
	// A snapshot without a WAL will make recovery fail after taking the lock.
	if err := os.WriteFile(filepath.Join(dir, "orphan.snap"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	o := options{nodeID: "n1", join: true, dataDir: dir, logLevel: "info",
		raftAddr: "127.0.0.1:0", httpAddr: "127.0.0.1:0", election: time.Second, heartbeat: 10 * time.Millisecond}
	if err := run(o); !errors.Is(err, raft.ErrCorrupt) {
		t.Fatalf("expected corrupt storage, got %v", err)
	}
	storage, err := raft.OpenFileStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	storage.Close()
}

func TestParsePeers(t *testing.T) {
	c, err := parsePeers("a=h1:1, b=h2:2", "b=h2:8,a=h1:8")
	if err != nil {
		t.Fatal(err)
	}
	if m, _ := c.Find("a"); m.RaftAddr != "h1:1" || m.HTTPAddr != "h1:8" {
		t.Fatalf("%+v", m)
	}
	for _, bad := range [][2]string{
		{"", ""},
		{":9001,:9002", ":8001,:8002"}, // the old positional format
		{"a=h:1,a=h:2", "a=h:8"},
		{"a=h:1", "b=h:8"},
		{"a=h:1,b=h:2", "a=h:8"},
		{"a=h:1,b=h:1", "a=h:8,b=h:9"},
		{"a=noport", "a=h:8"},
	} {
		if _, err := parsePeers(bad[0], bad[1]); err == nil {
			t.Errorf("accepted %q %q", bad[0], bad[1])
		}
	}
}

// Regression: a node missing from its own peer list used to add itself under a
// second address and count itself twice.
func TestNodeMustBeInItsPeerList(t *testing.T) {
	base := options{nodeID: "n9", peers: "n1=h:1", peerHTTP: "n1=h:2", logLevel: "info",
		election: time.Second, heartbeat: 10 * time.Millisecond, dataDir: t.TempDir()}
	if err := run(base); err == nil || !strings.Contains(err.Error(), "does not include this node") {
		t.Fatalf("got %v", err)
	}
	o := base
	o.join = true
	if err := run(o); err == nil || !strings.Contains(err.Error(), "mutually exclusive") {
		t.Fatalf("got %v", err)
	}
	o = base
	o.election = 20 * time.Millisecond
	if err := run(o); err == nil || !strings.Contains(err.Error(), "election-timeout") {
		t.Fatalf("got %v", err)
	}
}
