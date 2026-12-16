//go:build integration

package integrationtests

import (
	"fmt"
	"sync"
	"testing"
	"time"

	noderunner "github.com/dracory/noderunner"
	"github.com/dracory/nodestore"
)

// TestLeaseStoreMultiDialect exercises the lease store's natural-key inserts,
// expiry takeover, runner upserts, and competing claims on every integration
// database. The workflow and runner IDs are unique per test run, so the rows
// do not interfere with repeated runs against the shared server databases.
func TestLeaseStoreMultiDialect(t *testing.T) {
	for _, kind := range databaseKinds {
		kind := kind
		t.Run(kind, func(t *testing.T) {
			target := openTestDatabase(t, kind)
			store, err := nodestore.NewEntityLeaseStoreFromDB(target.sqlDB)
			if err != nil {
				t.Fatalf("create lease store on %s: %v", kind, err)
			}

			base := target.workflow + "-lease"
			runnerA := base + "-runner-a"
			runnerB := base + "-runner-b"

			held, holder, err := store.ClaimLease(base, runnerA, time.Minute)
			if err != nil || !held || holder != "" {
				t.Fatalf("first claim: held=%v holder=%q err=%v", held, holder, err)
			}
			held, holder, err = store.ClaimLease(base, runnerB, time.Minute)
			if err != nil || held || holder != runnerA {
				t.Fatalf("rival claim: held=%v holder=%q err=%v", held, holder, err)
			}
			renewed, err := store.RenewLease(base, runnerA, time.Minute)
			if err != nil || !renewed {
				t.Fatalf("renew own lease: renewed=%v err=%v", renewed, err)
			}
			if err := store.ReleaseLease(base, runnerA); err != nil {
				t.Fatalf("release lease: %v", err)
			}
			held, holder, err = store.ClaimLease(base, runnerB, time.Minute)
			if err != nil || !held || holder != "" {
				t.Fatalf("claim after release: held=%v holder=%q err=%v", held, holder, err)
			}

			expiredWorkflow := base + "-expired"
			held, _, err = store.ClaimLease(expiredWorkflow, runnerA, -time.Minute)
			if err != nil || !held {
				t.Fatalf("seed expired claim: held=%v err=%v", held, err)
			}
			held, holder, err = store.ClaimLease(expiredWorkflow, runnerB, time.Minute)
			if err != nil || !held || holder != "" {
				t.Fatalf("expired takeover: held=%v holder=%q err=%v", held, holder, err)
			}

			if err := store.UpsertRunner(noderunner.Runner{RunnerID: runnerA, Hostname: "integration", Version: "test", RunningCount: 1}); err != nil {
				t.Fatalf("insert runner: %v", err)
			}
			if err := store.UpsertRunner(noderunner.Runner{RunnerID: runnerA, Hostname: "integration", Version: "test", RunningCount: 2}); err != nil {
				t.Fatalf("update runner: %v", err)
			}
			if err := store.UpsertRunner(noderunner.Runner{RunnerID: runnerA, Hostname: "integration", Version: "test", RunningCount: 2}); err != nil {
				t.Fatalf("repeat unchanged runner upsert: %v", err)
			}
			runners, err := store.ListRunners()
			if err != nil {
				t.Fatalf("list runners: %v", err)
			}
			foundRunner := false
			for _, runner := range runners {
				if runner.RunnerID == runnerA {
					foundRunner = true
					if runner.RunningCount != 2 {
						t.Fatalf("runner running count = %d, want 2", runner.RunningCount)
					}
				}
			}
			if !foundRunner {
				t.Fatalf("upserted runner %s not listed", runnerA)
			}

			contendedWorkflow := base + "-contended"
			const contenders = 6
			type claimResult struct {
				runner string
				held   bool
				holder string
				err    error
			}
			results := make(chan claimResult, contenders)
			var wg sync.WaitGroup
			for i := 0; i < contenders; i++ {
				i := i
				wg.Add(1)
				go func() {
					defer wg.Done()
					runner := fmt.Sprintf("%s-contender-%d", base, i)
					held, holder, err := store.ClaimLease(contendedWorkflow, runner, time.Minute)
					results <- claimResult{runner: runner, held: held, holder: holder, err: err}
				}()
			}
			wg.Wait()
			close(results)

			winners := 0
			winner := ""
			for result := range results {
				if result.err != nil {
					t.Fatalf("concurrent claim for %s: %v", result.runner, result.err)
				}
				if result.held {
					winners++
					winner = result.runner
				}
			}
			if winners != 1 {
				t.Fatalf("concurrent lease winners = %d, want exactly 1", winners)
			}
			leases, err := store.ListLeases()
			if err != nil {
				t.Fatalf("list leases: %v", err)
			}
			foundContended := false
			for _, lease := range leases {
				if lease.WorkflowID == contendedWorkflow {
					foundContended = true
					if lease.RunnerID != winner {
						t.Fatalf("stored contender holder = %q, want winner %q", lease.RunnerID, winner)
					}
				}
			}
			if !foundContended {
				t.Fatal("contended lease row not listed")
			}
		})
	}
}
