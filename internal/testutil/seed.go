// Package testutil contains helpers shared by the fault-injection tests.
package testutil

import (
	"math/rand/v2"
	"os"
	"strconv"
	"testing"
)

// Seed lets a failing run's random inputs be replayed. Goroutine scheduling,
// election timers and the number of operations completed still vary.
func Seed(t *testing.T) uint64 {
	t.Helper()
	seed := rand.Uint64()
	if raw, ok := os.LookupEnv("RAFT_TEST_SEED"); ok {
		n, err := strconv.ParseUint(raw, 10, 64)
		if err != nil {
			t.Fatalf("invalid RAFT_TEST_SEED: %v", err)
		}
		seed = n
	}
	t.Logf("RAFT_TEST_SEED=%d", seed)
	return seed
}
