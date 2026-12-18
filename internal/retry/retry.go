// Package retry runs an operation with exponential backoff and full jitter.
package retry

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"
)

// Permanent marks an error that retrying will not fix (bad request, unknown chat).
type Permanent struct{ Err error }

func (p Permanent) Error() string { return p.Err.Error() }
func (p Permanent) Unwrap() error { return p.Err }

func IsPermanent(err error) bool {
	var p Permanent
	return errors.As(err, &p)
}

type Policy struct {
	MaxAttempts int
	Base        time.Duration // delay before the 2nd attempt, doubled each time
	Max         time.Duration // cap for a single delay
}

// Delay before attempt n+1 after n failed attempts. Full jitter (random
// between 0 and the exponential value) spreads retries of many workers, so
// a recovering dependency is not hit by all of them at the same moment.
func (p Policy) Delay(failed int) time.Duration {
	exp := p.Base << min(failed-1, 30) // shift capped: no overflow
	if exp <= 0 || exp > p.Max {
		exp = p.Max
	}
	return time.Duration(rand.Int64N(int64(exp) + 1)) //nolint:gosec // jitter, not a secret
}

// Do calls fn until it succeeds, returns a Permanent error, runs out of
// attempts or ctx is done. It returns the number of attempts made.
func Do(ctx context.Context, p Policy, fn func(ctx context.Context) error) (int, error) {
	var err error
	for attempt := 1; attempt <= p.MaxAttempts; attempt++ {
		if err = fn(ctx); err == nil || IsPermanent(err) {
			return attempt, err
		}
		if attempt == p.MaxAttempts {
			break
		}
		timer := time.NewTimer(p.Delay(attempt))
		select {
		case <-ctx.Done():
			timer.Stop()
			return attempt, errors.Join(err, ctx.Err())
		case <-timer.C:
		}
	}
	return p.MaxAttempts, err
}
