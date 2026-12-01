package budget

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/tr1v3r/airlock"
)

func TestDonationRetriesSameFrozenChunk(t *testing.T) {
	for _, tc := range []struct {
		name      string
		committed bool
	}{
		{"lost request", false},
		{"lost reply", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := baseOpts()
			opts.LowPeriods = 1
			src := &fakeSource{capacity: 4}
			m := mustManager(t, src, opts)
			chunk, err := src.Acquire(context.Background(), "gw", 4)
			if err != nil {
				t.Fatal(err)
			}
			calls := 0
			m.chunks = []chunkLease{&callbackLease{chunkLease: chunk, release: func(ctx context.Context) error {
				calls++
				if calls == 1 {
					if tc.committed {
						_ = chunk.Release(ctx)
					}
					return errors.New("transport failure")
				}
				if p, err := m.TryAcquire("other", 1); !errors.Is(err, airlock.ErrWouldBlock) {
					t.Fatalf("admitted during cleanup: permit=%v err=%v", p, err)
				}
				return chunk.Release(ctx)
			}}}
			m.step()
			if calls != 1 || m.Held() != 0 || len(m.returns) != 1 {
				t.Fatalf("first donation: calls=%d held=%d pending=%d", calls, m.Held(), len(m.returns))
			}
			if tc.committed {
				// A different tenant can already own the capacity.
				if _, err := src.Acquire(context.Background(), "successor", 4); err != nil {
					t.Fatal(err)
				}
			}
			m.step()
			m.step()
			wantLive := 0
			if tc.committed {
				wantLive = 4
			}
			if calls != 2 || len(m.returns) != 0 || src.live != wantLive || src.leases[0].renewed != 1 {
				t.Fatalf("after cleanup: calls=%d pending=%d live=%d renewals=%d", calls, len(m.returns), src.live, src.leases[0].renewed)
			}
		})
	}
}

func TestCloseRetriesFailedDonation(t *testing.T) {
	opts := baseOpts()
	opts.LowPeriods = 1
	m := mustManager(t, &fakeSource{}, opts)
	failure := errors.New("lost reply")
	chunk := &fakeLease{weight: 1, releaseErr: failure}
	m.chunks = []chunkLease{chunk}
	m.step()
	if err := m.Close(context.Background()); !errors.Is(err, failure) {
		t.Fatalf("Close=%v", err)
	}
	if len(m.returns) != 1 || m.Held() != 0 {
		t.Fatal("Close lost or readmitted frozen donation")
	}
	chunk.releaseErr = nil
	if err := m.Close(context.Background()); err != nil || chunk.released != 3 || len(m.returns) != 0 {
		t.Fatalf("Close retry=%v releases=%d pending=%d", err, chunk.released, len(m.returns))
	}
}

func TestExpiredDonationStopsRetrying(t *testing.T) {
	m := mustManager(t, &fakeSource{}, baseOpts())
	c := &fakeLease{weight: 1, releaseErr: errors.New("unavailable")}
	m.returns = []frozenReturn{{lease: c, retryUntil: time.Now()}}
	m.step()
	if c.released != 0 || len(m.returns) != 0 || m.Held() != 0 {
		t.Fatal("expired donation was retained, retried, or readmitted")
	}
}

func TestCloseDuringDonationRecoversCanceledRelease(t *testing.T) {
	opts := baseOpts()
	opts.LowPeriods = 1
	m := mustManager(t, &fakeSource{}, opts)
	entered := make(chan struct{})
	done := make(chan struct{})
	calls := 0
	m.chunks = []chunkLease{&callbackLease{chunkLease: &fakeLease{weight: 1}, release: func(ctx context.Context) error {
		calls++
		if calls == 1 {
			close(entered)
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	}}}
	go func() {
		defer close(done)
		m.step()
	}()
	<-entered
	if err := m.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	<-done
	if calls != 2 || len(m.returns) != 0 {
		t.Fatalf("after Close: calls=%d pending=%d", calls, len(m.returns))
	}
}

func TestUncertainReturnsBoundedAcrossGrowth(t *testing.T) {
	opts := baseOpts()
	opts.LowPeriods = 1
	opts.MaxChunks = 1
	m := mustManager(t, &fakeSource{}, opts)
	old := &fakeLease{weight: 1, releaseErr: errors.New("unavailable")}
	m.chunks = []chunkLease{old}
	m.step()
	active := &fakeLease{weight: 1}
	m.chunks = []chunkLease{active}
	m.step()
	if active.released != 0 || len(m.returns) != 1 || m.Held() != 1 {
		t.Fatal("full cleanup queue allowed another donation or blocked existing capacity")
	}

	old.releaseErr = airlock.ErrSubmitExpired
	m.step()
	if old.released != 3 || active.released != 1 || len(m.returns) != 0 || m.Held() != 0 {
		t.Fatalf("old=%d active=%d pending=%d held=%d", old.released, active.released, len(m.returns), m.Held())
	}
}
