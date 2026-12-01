package budget

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestPendingRequestWithCoarseDenominations(t *testing.T) {
	for _, tc := range []struct {
		name                                 string
		weight, maxHeld, maxChunks, wantHeld int
		wantGrant                            bool
	}{
		{"one small request", 1, 8, 2, 4, true},
		{"remaining gap after first chunk", 5, 8, 2, 8, true},
		{"headroom alone does not round up", 4, 8, 2, 4, true},
		{"respect holding limit", 5, 7, 2, 4, false},
		{"respect chunk limit", 5, 8, 1, 4, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := baseOpts()
			opts.Denominations = []int{4}
			opts.MaxHeld, opts.MaxChunks = tc.maxHeld, tc.maxChunks
			m := mustManager(t, &fakeSource{}, opts)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)
			go func() {
				p, err := m.Acquire(ctx, "tenant", tc.weight)
				if p != nil {
					p.Release()
				}
				done <- err
			}()
			waitPending(t, m, 1)
			m.step()
			if got := m.Held(); got != tc.wantHeld {
				t.Fatalf("held %d, want %d", got, tc.wantHeld)
			}
			if !tc.wantGrant {
				cancel()
			}
			select {
			case err := <-done:
				if (tc.wantGrant && err != nil) || (!tc.wantGrant && !errors.Is(err, context.Canceled)) {
					t.Fatalf("Acquire returned %v, wantGrant=%t", err, tc.wantGrant)
				}
			case <-time.After(time.Second):
				t.Fatal("waiting request did not complete")
			}
		})
	}
}
