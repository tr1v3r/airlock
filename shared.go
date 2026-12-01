package airlock

import (
	"context"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/tr1v3r/airlock/internal/protocol"
)

// SharedOptions specifies one backend resource and bounded network polling.
// NewShared fills zero protocol fields with the defaults documented below.
// Resource and Config.Admission.Capacity are required. Admission queue limits
// remain unchanged: zero disables waiting. There is no implicit renewal or
// background acquisition worker.
type SharedOptions struct {
	// Resource is a nonempty UTF-8 name without NUL, at most 256 bytes, shared by all contenders.
	Resource string
	// Config fixes queue/lease policy; Admission.Capacity is a first-creation hint.
	// Current capacity is backend-owned and changes via Resize. Zero protocol fields
	// default to LeaseTTL=30s, MaxWait=30s, SubmitWindow=5s, Retention=1m, and
	// MaxRecords=1000000. All clients must use the same resolved queue/lease policy.
	Config ResourceConfig
	// OperationTimeout bounds each backend call and each Renew/Release operation,
	// including waiting for another lease operation; zero defaults to 5s.
	// Nonzero values must be positive and at most one minute.
	OperationTimeout time.Duration
	// PollInterval is the mean delay after each queued response; zero defaults to 50ms.
	// Each delay is sampled uniformly within +/-20% (rounded down to nanoseconds),
	// independently on every poll. Backend call time is additional.
	// Nonzero values must be positive and at most one minute.
	PollInterval time.Duration
	// ClockSkewAllowance reserves time for a known bound on client/backend clock
	// offset. Zero preserves the original deadlines (no skew allowance). Positive
	// values must be whole milliseconds and less than half both SubmitWindow and
	// MaxWait. This client-local setting shortens submission and waiting deadlines,
	// including an earlier caller deadline; it does not extend lease validity.
	ClockSkewAllowance time.Duration
}

// Shared coordinates admission to a resource through an injected Driver.
// The driver determines the sharing scope. Grants are time-bounded leases.
// Shared never closes the driver or its connections. Use NewShared; the zero
// value is unusable. It is safe for concurrent use with a concurrency-safe Driver.
// An acquisition context only controls waiting; delivered leases have their own
// lifetime. Backend failures never fall back to local admission.
type Shared struct {
	// driver is the caller-owned, concurrency-safe backend adapter.
	driver Driver
	// options is an immutable deep copy with protocol defaults resolved.
	options SharedOptions
}

// NewShared creates shared admission through a driver and snapshots its options.
// Construction performs no backend I/O and acquires no tokens. The caller owns
// the driver and its connections; Acquire starts admission.
func NewShared(d Driver, options SharedOptions) (*Shared, error) {
	options = options.withDefaults()
	if d == nil || options.Resource == "" || !validText(options.Resource) || len(options.Resource) > 256 ||
		options.OperationTimeout <= 0 || options.OperationTimeout > time.Minute || options.PollInterval <= 0 || options.PollInterval > time.Minute {
		return nil, ErrInvalidConfig
	}
	if err := validConfig(options.Config); err != nil {
		return nil, err
	}

	allowance := options.ClockSkewAllowance
	// Check each upper bound before subtraction; never multiply an untrusted
	// duration by two (which could overflow). Both windows need room for +/-skew.
	if allowance < 0 || allowance%time.Millisecond != 0 || allowance >= options.Config.SubmitWindow ||
		allowance >= options.Config.MaxWait || allowance >= options.Config.SubmitWindow-allowance || allowance >= options.Config.MaxWait-allowance {
		return nil, ErrInvalidConfig
	}

	data, _ := json.Marshal(options)
	var copied SharedOptions
	_ = json.Unmarshal(data, &copied)
	return &Shared{driver: d, options: copied}, nil
}

// Acquire obtains one leased token for the default tenant under AcquireN
// waiting, cancellation and lease-lifecycle rules. A nil context panics.
func (d *Shared) Acquire(ctx context.Context) (*Lease, error) { return d.AcquireN(ctx, 1) }

// AcquireFor obtains one leased token for a named tenant under AcquireNFor
// validation, waiting and lease-lifecycle rules. A nil context panics.
func (d *Shared) AcquireFor(ctx context.Context, tenant string) (*Lease, error) {
	return d.AcquireNFor(ctx, tenant, 1)
}

// AcquireN obtains n leased tokens atomically for the default tenant. A nil
// context panics. Invalid weights fail before checking cancellation. Queued
// requests are polled until grant, cancellation, expiry or backend failure.
// Errors return a nil lease; after submission, bounded Cancel cleanup may delay
// return beyond ctx and its error is joined. Remote state can remain uncertain.
// Successful leases require explicit renewal/release; later cancellation of ctx
// does not invalidate them. Stop work on Done before releasing capacity.
func (d *Shared) AcquireN(ctx context.Context, n int) (*Lease, error) {
	return d.acquire(ctx, "", n)
}

// AcquireNFor obtains n leased tokens atomically for an explicitly named tenant.
// A nil context panics; an empty tenant returns ErrInvalidTenant before weight
// checks. Names must be UTF-8 without NUL and at most 256 bytes. The caller
// authenticates tenant identity; all other rules are those of AcquireN.
func (d *Shared) AcquireNFor(ctx context.Context, tenant string, n int) (*Lease, error) {
	if ctx == nil {
		panic("airlock: nil context")
	}
	if tenant == "" {
		return nil, ErrInvalidTenant
	}
	return d.acquire(ctx, tenant, n)
}

// execute bounds one driver call and records its start for conservative local lease timing.
func (d *Shared) execute(ctx context.Context, operation func(context.Context) (Result, error)) (Result, time.Time, error) {
	op, cancel := context.WithTimeout(ctx, d.options.OperationTimeout)
	defer cancel()
	start := time.Now()
	if err := op.Err(); err != nil {
		return Result{}, start, err
	}

	result, err := operation(op)
	// Even a driver that reports success after its I/O deadline cannot authorize work.
	if err == nil {
		err = op.Err()
	}
	return result, start, err
}

// pollDelay spreads observations without changing the expected waiting delay.
// SharedOptions bounds interval to (0, 1 minute], so the range cannot overflow.
func pollDelay(interval time.Duration) time.Duration {
	jitter := interval / 5
	// Include both endpoints so the discrete distribution is symmetric about interval.
	return interval - jitter + time.Duration(rand.Int64N(int64(2*jitter)+1))
}

// acquire submits once, polls queued outcomes, and attempts bounded cancellation on failure.
func (d *Shared) acquire(ctx context.Context, tenant string, n int) (*Lease, error) {
	if ctx == nil {
		panic("airlock: nil context")
	}
	if n <= 0 {
		return nil, ErrInvalidWeight
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	now := time.Now()
	allowance := d.options.ClockSkewAllowance
	r := NewRequest(now.Add(d.options.Config.SubmitWindow - allowance))
	r.Resource = d.options.Resource
	r.Config = d.options.Config
	r.Tenant = tenant
	r.Weight = n
	r.WaitUntil = now.Add(r.Config.MaxWait).UTC().Truncate(time.Millisecond)
	folded := false
	if deadline, ok := ctx.Deadline(); ok && deadline.Before(r.WaitUntil) {
		r.WaitUntil = deadline.UTC().Truncate(time.Millisecond)
		folded = true
	}

	if allowance > 0 {
		r.WaitUntil = r.WaitUntil.Add(-allowance)
		// A short caller deadline can consume the entire conservative waiting
		// budget. No command has been sent, so there is nothing to cancel.
		if !time.Now().Before(r.WaitUntil) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return nil, ErrLeaseLost
		}
	}

	if err := validRequest(r); err != nil {
		return nil, err
	}

	operation := func(ctx context.Context) (Result, error) { return d.driver.Submit(ctx, r) }

	for {
		result, start, err := d.execute(ctx, operation)
		if err == nil {
			err = ctx.Err()
		}

		if err == nil {
			switch result.Status {
			case Granted:
				deadline := start.Add(result.Remaining)
				if result.LeaseID == "" || result.Weight != n || result.Remaining <= 0 ||
					result.Remaining > r.Config.LeaseTTL || !time.Now().Before(deadline) {
					err = ErrLeaseLost
				} else {
					lease := &Lease{client: d, request: r, id: result.LeaseID, deadline: deadline, done: make(chan struct{}), operations: make(chan struct{}, 1)}
					lease.mu.Lock()
					lease.timer = time.AfterFunc(time.Until(deadline), lease.expire)
					lease.mu.Unlock()
					return lease, nil
				}

			case Queued:
				timer := time.NewTimer(pollDelay(d.options.PollInterval))

				select {
				case <-ctx.Done():
					timer.Stop()
					err = ctx.Err()
				case <-timer.C:
					operation = func(ctx context.Context) (Result, error) { return d.driver.Observe(ctx, r) }
					continue
				}

			default:
				// The waiting deadline was folded from the caller's context, so
				// backend expiry of that request IS the caller's deadline observed
				// from the authoritative side. Report it deterministically whichever
				// side is noticed first; the terminal fact is preserved too. An
				// unfolded window keeps ErrLeaseLost, and external cancellation
				// never reaches this branch (it exits via ctx.Err above).
				if folded && result.Status == Expired {
					err = errors.Join(context.DeadlineExceeded, ErrLeaseLost)
				} else {
					err = ErrLeaseLost
				}
			}
		}

		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), d.options.OperationTimeout)
		_, _, cleanupErr := d.execute(cleanup, func(ctx context.Context) (Result, error) { return d.driver.Cancel(ctx, r) })
		cancel()
		// The caller deadline may become visible during cleanup after the backend
		// already reported expiry. Preserve both cancellation and the terminal fact.
		if errors.Is(err, ErrLeaseLost) {
			if ctxErr := ctx.Err(); ctxErr != nil {
				err = errors.Join(ctxErr, err)
			}
		}
		return nil, errors.Join(err, cleanupErr)
	}
}

// Lease owns a time-bounded whole allocation. Do not copy it. Callers must stop
// work when Done closes or Valid is false, and release only after work stops.
// Expiry reclaims accounting but cannot stop CPU work or fence external writes.
// Lease methods are safe for concurrent use. Renew and Release are serialized;
// acquiring-context cancellation is unrelated. Obtain handles from Shared;
// the zero value is not usable, and operation contexts must be non-nil.
type Lease struct {
	// operations serializes backend Renew/Release calls with cancellable waiting.
	operations chan struct{}
	// mu protects local validity and timer state without blocking expiry on network I/O.
	mu sync.Mutex
	// client retains the backend and timeout policy used for this acquisition.
	client *Shared
	// request is the unchanged submission retained for renewal and recovery.
	request Request
	// id is the backend grant identity, not a downstream fencing token.
	id string
	// deadline subtracts the full backend round trip from reported remaining validity.
	deadline time.Time
	// timer closes local validity at deadline; Valid also checks the clock directly.
	timer *time.Timer
	// done closes permanently when local validity ends.
	done chan struct{}
	// closed prevents any later response from resurrecting this handle.
	closed bool
}

// invalidateLocked permanently closes Done and stops the timer; l.mu must be held.
func (l *Lease) invalidateLocked() {
	if !l.closed {
		l.closed = true
		close(l.done)
		if l.timer != nil {
			l.timer.Stop()
		}
	}
}

// expire rechecks the deadline under l.mu, including after a delayed timer callback.
func (l *Lease) expire() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !time.Now().Before(l.deadline) {
		l.invalidateLocked()
	}
}

// Done closes on expiry, uncertain renewal, or a release attempt. It never reopens.
func (l *Lease) Done() <-chan struct{} { return l.done }

// Valid checks the deadline directly, even if a paused process delayed its timer.
func (l *Lease) Valid() bool {
	l.expire()
	l.mu.Lock()
	defer l.mu.Unlock()
	return !l.closed
}

// Weight returns the atomic allocation size.
func (l *Lease) Weight() int { return l.request.Weight }

// Renew explicitly extends a live lease. Any error invalidates it permanently.
// A response after the previous local deadline never resurrects the lease.
// Each successful call resets backend validity by LeaseTTL; there is no automatic
// renewal. An ambiguous response is not automatically retried.
func (l *Lease) Renew(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, l.client.options.OperationTimeout)
	defer cancel()
	if err := l.enterOperation(ctx); err != nil {
		l.mu.Lock()
		l.invalidateLocked()
		l.mu.Unlock()
		return err
	}
	defer func() { <-l.operations }()
	if !l.Valid() {
		return ErrLeaseLost
	}

	result, start, err := l.client.execute(ctx, func(ctx context.Context) (Result, error) {
		return l.client.driver.Renew(ctx, LeaseRef{Request: l.request, ID: l.id})
	})
	l.mu.Lock()
	defer l.mu.Unlock()
	deadline := start.Add(result.Remaining)
	if err == nil && (l.closed || !time.Now().Before(l.deadline) || result.Status != Granted ||
		result.LeaseID != l.id || result.Weight != l.request.Weight || result.Remaining <= 0 ||
		result.Remaining > l.request.Config.LeaseTTL || !time.Now().Before(deadline)) {
		err = ErrLeaseLost
	}

	if err != nil {
		l.invalidateLocked()
		return err
	}

	l.deadline = deadline
	l.timer.Stop()
	l.timer = time.AfterFunc(time.Until(deadline), l.expire)
	return nil
}

// Release invalidates locally immediately, before waiting for any in-flight
// renewal or backend I/O. Waiting obeys ctx and OperationTimeout.
// On errors the result is unknown; retry
// this same method for cleanup. Success means a matching terminal record exists.
// Stop protected work before calling. After history is reclaimed, cleanup may
// return a protocol error even if an earlier release succeeded.
func (l *Lease) Release(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, l.client.options.OperationTimeout)
	defer cancel()
	l.mu.Lock()
	l.invalidateLocked()
	l.mu.Unlock()
	if err := l.enterOperation(ctx); err != nil {
		return err
	}
	defer func() { <-l.operations }()
	result, _, err := l.client.execute(ctx, func(ctx context.Context) (Result, error) {
		return l.client.driver.Release(ctx, LeaseRef{Request: l.request, ID: l.id})
	})
	if err == nil && result.Status != Released && result.Status != Expired && result.Status != Cancelled {
		return ErrLeaseLost
	}
	return err
}

// enterOperation gives cancellation precedence before and after gate acquisition.
// Local invalidation uses mu independently and never waits for backend I/O.
func (l *Lease) enterOperation(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case l.operations <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-l.operations
			return err
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// withDefaults normalizes client configuration before validation and snapshotting.
// Direct Driver/Transition callers still supply a complete ResourceConfig.
// Only zero selects a default; invalid nonzero values remain validation errors.
// withDefaults normalizes client configuration before validation and snapshotting.
// Direct Driver/Transition callers still supply a complete ResourceConfig.
// Only zero selects a default; invalid nonzero values remain validation errors.
func (o SharedOptions) withDefaults() SharedOptions {
	if o.Config.LeaseTTL == 0 {
		o.Config.LeaseTTL = protocol.DefaultLeaseTTL
	}

	if o.Config.MaxWait == 0 {
		o.Config.MaxWait = 30 * time.Second
	}

	if o.Config.SubmitWindow == 0 {
		o.Config.SubmitWindow = 5 * time.Second
	}

	if o.Config.Retention == 0 {
		o.Config.Retention = time.Minute
	}

	if o.Config.MaxRecords == 0 {
		o.Config.MaxRecords = maxCountLimit
	}

	if o.OperationTimeout == 0 {
		o.OperationTimeout = 5 * time.Second
	}

	if o.PollInterval == 0 {
		o.PollInterval = 50 * time.Millisecond
	}
	return o
}

// DistributedOptions is the former name for SharedOptions.
//
// Deprecated: Use SharedOptions instead.
type DistributedOptions = SharedOptions

// Distributed is the former name for Shared.
//
// Deprecated: Use Shared instead.
type Distributed = Shared

// NewDistributed constructs shared admission using the former API name.
//
// Deprecated: Use NewShared instead.
func NewDistributed(driver Driver, options DistributedOptions) (*Distributed, error) {
	return NewShared(driver, options)
}
