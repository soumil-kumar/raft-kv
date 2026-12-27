package raft

import (
	"context"
	"errors"
	"testing"
	"time"
)

// On a short log even a learner that has never responded is within promoteLag.
// Promoting it would leave a single-voter cluster unable to commit or recover.
func TestPromotionRequiresReachableLearner(t *testing.T) {
	c := newCluster(t, 1, nil)
	l := c.leader()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	const id = "n2"
	if err := l.raft.AddLearner(ctx, Member{ID: id, RaftAddr: id}); err != nil {
		t.Fatal(err)
	}
	reject := func(why string) {
		t.Helper()
		before := l.raft.Status()
		err := l.raft.Promote(ctx, id)
		after := l.raft.Status()
		t.Logf("%s: promotion returned %v, role=%s commit=%d last=%d", why, err, after.Role, after.CommitIndex, after.LastIndex)
		if err == nil || after.Role != "leader" || after.LastIndex != before.LastIndex {
			t.Fatalf("%s: promotion must be refused before appending: %+v", why, after)
		}
		if err := propose(l, why, time.Second); err != nil {
			t.Fatalf("%s: original quorum could not write: %v", why, err)
		}
	}
	reject("never contacted")

	c.nodes[id] = &node{id: id, dir: t.TempDir()}
	c.nodes[id].stall.Store(true)
	learner := c.startWith(id, Configuration{})
	start := time.Now()
	eventually(t, 3*time.Second, "heartbeat while the learner's disk is stalled", func() bool {
		l.raft.mu.Lock()
		defer l.raft.mu.Unlock()
		p := l.raft.peers[id]
		return p != nil && p.lastAck.After(start) && p.match == 0
	})
	reject("heartbeat without durable replication")
	learner.stall.Store(false)
	eventually(t, 3*time.Second, "learner to catch up", func() bool {
		st := l.raft.Status()
		return st.Match[id] == st.LastIndex
	})
	c.net.partition([]string{l.id}, []string{id})
	reject("partitioned after catching up")
	learner.stall.Store(true)
	c.net.heal()
	for range promoteLag + 1 {
		c.write("while behind")
	}
	reject("responsive but too far behind")
	learner.stall.Store(false)
	eventually(t, 3*time.Second, "promotion after recovery", func() bool {
		return l.raft.Promote(ctx, id) == nil
	})
	c.write("after promotion")
	if got := c.converge(); len(got) != promoteLag+6 {
		t.Fatalf("unexpected command count: %d", len(got))
	}
}

// A leader and a learner alone cannot commit a promotion. The two other
// voters can elect a replacement under the old configuration and overwrite it.
func TestUncommittedPromotionRollsBackAfterFailover(t *testing.T) {
	c := newCluster(t, 3, nil)
	old := c.leader()
	majority := c.others(old.id)
	const id = "n4"
	c.nodes[id] = &node{id: id, dir: t.TempDir()}
	c.startWith(id, Configuration{})
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := old.raft.AddLearner(ctx, Member{ID: id, RaftAddr: id}); err != nil {
		t.Fatal(err)
	}
	c.converge()
	before := old.raft.Status().CommitIndex
	c.net.partition([]string{old.id, id}, majority)
	if err := old.raft.Promote(ctx, id); !errors.Is(err, ErrLeadershipLost) {
		t.Fatalf("isolated leader's promotion: %v", err)
	}
	if st := old.raft.Status(); st.LastIndex != before+1 || st.CommitIndex != before {
		t.Fatalf("expected a pending promotion: %+v", st)
	}
	replacement := c.leader(majority...)
	if err := propose(replacement, "before healing", time.Second); err != nil {
		t.Fatal(err)
	}
	c.net.heal()
	c.converge()
	for _, n := range c.live() {
		conf := Configuration{Members: n.raft.Status().Members}
		if m, ok := conf.Find(id); !ok || !m.Learner {
			t.Fatalf("%s: uncommitted promotion survived: %+v", n.id, conf)
		}
	}
	eventually(t, 3*time.Second, "promotion on the replacement leader", func() bool {
		return replacement.raft.Promote(ctx, id) == nil
	})
	c.write("after promotion")
	if got := c.converge(); len(got) != 2 {
		t.Fatalf("unexpected command history: %v", got)
	}
}
