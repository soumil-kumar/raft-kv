package store

import (
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
)

func TestScanRejectsInvalidLimit(t *testing.T) {
	s := &Store{fsm: newFSM()}
	for _, n := range []int{-1, 0} {
		if _, err := s.Scan(context.Background(), "", n, true); err == nil {
			t.Errorf("accepted limit %d", n)
		}
	}
}

func TestScanFirstMatchingKeys(t *testing.T) {
	s := &Store{fsm: newFSM()}
	var want []KV
	for i := range 513 {
		k := fmt.Sprintf("user/%04d", i)
		it := Item{Value: fmt.Sprint(i), Version: uint64(i + 1)}
		s.fsm.execute(command{op: opSet, key: k, value: it.Value}, it.Version)
		want = append(want, KV{k, it})
	}
	s.fsm.execute(command{op: opSet, key: "before"}, 514)
	s.fsm.execute(command{op: opSet, key: "users"}, 515)
	for _, limit := range []int{1, 2, 17, len(want) - 1, len(want), math.MaxInt} {
		got, err := s.Scan(context.Background(), "user/", limit, true)
		if err != nil || !slices.Equal(got, want[:min(limit, len(want))]) {
			t.Fatalf("incorrect scan with limit %d: %d results, err %v", limit, len(got), err)
		}
	}
	if got, err := s.Scan(context.Background(), "absent/", 1, true); err != nil || len(got) != 0 {
		t.Fatalf("no matches: got %v, err %v", got, err)
	}
}

// Compare scans against a fully sorted map through mutations and snapshot
// restores. Include duplicate requests and failed conditional writes.
func TestScanAfterMutationsAndRestore(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	m := newMachine()
	check := func(prefix string, limit int) {
		t.Helper()
		var want []KV
		for k, it := range m.items {
			if strings.HasPrefix(k, prefix) {
				want = append(want, KV{k, it})
			}
		}
		slices.SortFunc(want, func(a, b KV) int { return strings.Compare(a.Key, b.Key) })
		got, err := (&Store{fsm: m.fsm}).Scan(context.Background(), prefix, limit, true)
		if err != nil || !slices.Equal(got, want[:min(limit, len(want))]) {
			t.Fatalf("step %d, prefix %q, limit %d: got %d results, err %v", m.index, prefix, limit, len(got), err)
		}
	}
	for i := range 9000 {
		c := command{op: opSet, key: fmt.Sprintf("u/%04d", rng.IntN(3000)), value: fmt.Sprint(i), clientID: "c", seq: uint64(i + 1)}
		if rng.IntN(3) == 0 {
			c.op = opDelete
		}
		if rng.IntN(4) == 0 {
			c.ifVersion = u64(0)
		}
		m.do(c)
		if i%10 == 0 {
			m.do(c)
		}
		if i%500 == 0 {
			check("u/1", 17)
			check("", math.MaxInt)
		}
		if i == 5000 {
			data, err := m.Snapshot()()
			if err != nil {
				t.Fatal(err)
			}
			m.do(command{op: opSet, key: "discard-on-restore"})
			if err := m.Restore(data); err != nil {
				t.Fatal(err)
			}
			check("", math.MaxInt)
		}
	}
	for k := range m.items {
		m.do(command{op: opDelete, key: k})
		if len(m.items)%200 == 0 {
			check("", math.MaxInt)
		}
	}
	check("", 10)
}

func BenchmarkScanSmallLimit(b *testing.B) {
	s := &Store{fsm: newFSM()}
	for i := range 100_000 {
		s.fsm.execute(command{op: opSet, key: fmt.Sprintf("user/%06d", i)}, uint64(i+1))
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := s.Scan(context.Background(), "user/", 10, true); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkKeyChurn(b *testing.B) {
	f := newFSM()
	keys := make([]string, 100_000)
	for i := range keys {
		keys[i] = fmt.Sprintf("user/%06d", i)
		f.execute(command{op: opSet, key: keys[i]}, uint64(i+1))
	}
	rng := rand.New(rand.NewPCG(1, 2))
	b.ReportAllocs()
	for b.Loop() {
		k := keys[rng.IntN(len(keys))]
		f.execute(command{op: opDelete, key: k}, 0)
		f.execute(command{op: opSet, key: k}, 1)
	}
}
