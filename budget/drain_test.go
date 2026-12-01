package budget

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/tr1v3r/airlock"
)

// Exercise the Shared lease timers and state transitions on a virtual clock.
func TestDrainRenewsUntilReleaseOrCloseDeadline(t *testing.T) {
	for _, deadline := range []bool{false, true} {
		name := "release"
		if deadline {
			name = "deadline"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				pool := &poolHarness{}
				opts := integrationOptions(pool, "first")
				m, err := New(opts)
				if err != nil {
					t.Fatal(err)
				}
				holder, err := m.Acquire(t.Context(), "worker", testPoolCapacity)
				if err != nil {
					t.Fatal(err)
				}
				other, err := newSharedSource(opts)
				if err != nil {
					t.Fatal(err)
				}

				ctx, cancel := context.WithTimeout(t.Context(), 5*testLeaseTTL)
				defer cancel()
				done := make(chan error, 1)
				go func() { done <- m.Close(ctx) }()
				synctest.Wait()
				if _, err := m.TryAcquire("worker", 1); !errors.Is(err, ErrClosed) {
					t.Fatalf("new admission while draining: %v", err)
				}
				time.Sleep(2 * testLeaseTTL)
				if lease, err := other.Acquire(t.Context(), "second", testPoolCapacity); !errors.Is(err, airlock.ErrLeaseLost) || lease != nil {
					t.Fatalf("shared pool during drain: lease=%v err=%v", lease, err)
				}
				if deadline {
					if err := <-done; !errors.Is(err, context.DeadlineExceeded) {
						t.Fatalf("timed close: %v", err)
					}
					time.Sleep(2 * testLeaseTTL)
				} else {
					holder.Release()
					if err := <-done; err != nil {
						t.Fatal(err)
					}
				}
				lease, err := other.Acquire(t.Context(), "second", testPoolCapacity)
				if err != nil {
					t.Fatalf("successor: %v", err)
				}
				if deadline {
					holder.Release()
					if err := m.Close(t.Context()); err != nil {
						t.Fatalf("cleanup retry: %v", err)
					}
				}
				if err := lease.Release(t.Context()); err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}

func TestClosePreservesRenewAlreadyInFlightForActiveWork(t *testing.T) {
	opts := baseOpts()
	opts.MinHeld = 1
	m := mustManager(t, &fakeSource{}, opts)
	m.step()
	holder, err := m.TryAcquire("worker", 1)
	if err != nil {
		t.Fatal(err)
	}
	entered, resume := make(chan struct{}), make(chan struct{})
	first := true
	original := m.chunks[0]
	m.chunks[0] = &callbackLease{chunkLease: original, renew: func(ctx context.Context) error {
		if first {
			first = false
			close(entered)
			<-resume
			if err := ctx.Err(); err != nil {
				t.Errorf("shutdown canceled renewal covering active work: %v", err)
			}
		}
		return original.Renew(ctx)
	}}
	go m.step()
	<-entered
	done := make(chan error, 1)
	go func() { done <- m.Close(t.Context()) }()
	<-m.lifetime.Done()
	// Wait for Close to finish propagating cancellation to child contexts.
	if _, err := m.TryAcquire("late", 1); !errors.Is(err, ErrClosed) {
		t.Fatalf("admission after freeze: %v", err)
	}
	close(resume)
	holder.Release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
