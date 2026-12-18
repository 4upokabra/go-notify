package retry

import (
	"context"
	"errors"
	"testing"
	"time"
)

var fast = Policy{MaxAttempts: 4, Base: time.Millisecond, Max: 4 * time.Millisecond}

func TestSucceedsAfterTransientErrors(t *testing.T) {
	calls := 0
	attempts, err := Do(context.Background(), fast, func(context.Context) error {
		calls++
		if calls < 3 {
			return errors.New("503")
		}
		return nil
	})
	if err != nil || attempts != 3 {
		t.Fatalf("attempts=%d err=%v, want 3 and nil", attempts, err)
	}
}

func TestStopsOnPermanentError(t *testing.T) {
	attempts, err := Do(context.Background(), fast, func(context.Context) error {
		return Permanent{Err: errors.New("400 bad chat id")}
	})
	if attempts != 1 || !IsPermanent(err) {
		t.Fatalf("attempts=%d err=%v, want 1 and a permanent error", attempts, err)
	}
}

func TestGivesUpAfterMaxAttempts(t *testing.T) {
	attempts, err := Do(context.Background(), fast, func(context.Context) error { return errors.New("down") })
	if attempts != 4 || err == nil {
		t.Fatalf("attempts=%d err=%v", attempts, err)
	}
}

func TestStopsWhenContextIsCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	slow := Policy{MaxAttempts: 10, Base: time.Hour, Max: time.Hour}
	go func() { time.Sleep(10 * time.Millisecond); cancel() }()
	started := time.Now()
	_, err := Do(ctx, slow, func(context.Context) error { return errors.New("down") })
	if !errors.Is(err, context.Canceled) || time.Since(started) > time.Second {
		t.Fatalf("err=%v after %s", err, time.Since(started))
	}
}

func TestDelayIsCappedAndJittered(t *testing.T) {
	p := Policy{MaxAttempts: 100, Base: 100 * time.Millisecond, Max: time.Second}
	for failed := 1; failed < 80; failed++ { // a large shift must not overflow
		if d := p.Delay(failed); d < 0 || d > time.Second {
			t.Fatalf("delay after %d failures = %s", failed, d)
		}
	}
}

func BenchmarkDelay(b *testing.B) {
	p := Policy{MaxAttempts: 5, Base: 200 * time.Millisecond, Max: 10 * time.Second}
	for i := range b.N {
		_ = p.Delay(i%5 + 1)
	}
}
