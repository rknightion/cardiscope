// SPDX-License-Identifier: Apache-2.0

package limit

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestCountSemaphore(t *testing.T) {
	t.Run("acquire release and timeout", func(t *testing.T) {
		sem := NewCountSemaphore(2)
		ctx := context.Background()

		if err := sem.Acquire(ctx, time.Second); err != nil {
			t.Fatalf("first Acquire: %v", err)
		}
		if err := sem.Acquire(ctx, time.Second); err != nil {
			t.Fatalf("second Acquire: %v", err)
		}

		if err := sem.Acquire(ctx, 0); !errors.Is(err, ErrPoolExhausted) {
			t.Fatalf("Acquire(timeout=0) err = %v, want ErrPoolExhausted", err)
		}
		if err := sem.Acquire(ctx, 15*time.Millisecond); !errors.Is(err, ErrPoolExhausted) {
			t.Fatalf("Acquire(timeout=15ms) err = %v, want ErrPoolExhausted", err)
		}

		sem.Release()
		if err := sem.Acquire(ctx, 0); err != nil {
			t.Fatalf("Acquire after Release: %v", err)
		}
		sem.Release()
		sem.Release()
		// Extra Release is safe and does not block.
		sem.Release()
	})

	t.Run("context cancellation", func(t *testing.T) {
		sem := NewCountSemaphore(1)
		if err := sem.Acquire(context.Background(), 0); err != nil {
			t.Fatalf("initial Acquire: %v", err)
		}
		defer sem.Release()

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := sem.Acquire(ctx, time.Second); !errors.Is(err, context.Canceled) {
			t.Fatalf("Acquire(cancelled ctx) err = %v, want context.Canceled", err)
		}
	})

	t.Run("limit less than 1 clamps to 1", func(t *testing.T) {
		for _, limit := range []int{-5, 0} {
			sem := NewCountSemaphore(limit)
			if err := sem.Acquire(context.Background(), 0); err != nil {
				t.Fatalf("limit=%d first Acquire: %v", limit, err)
			}
			if err := sem.Acquire(context.Background(), 0); !errors.Is(err, ErrPoolExhausted) {
				t.Fatalf("limit=%d second Acquire err = %v, want ErrPoolExhausted", limit, err)
			}
			sem.Release()
		}
	})
}

func TestBytePoolAcquireRelease(t *testing.T) {
	t.Run("limit enforcement", func(t *testing.T) {
		pool := NewBytePool(100)
		ctx := context.Background()

		if err := pool.Acquire(ctx, 0, 0); err != nil {
			t.Fatalf("Acquire(0) err = %v", err)
		}
		if err := pool.Acquire(ctx, -5, 0); err != nil {
			t.Fatalf("Acquire(-5) err = %v", err)
		}

		// Single-call limit exceeded check.
		if err := pool.Acquire(ctx, 101, time.Second); !errors.Is(err, ErrPoolLimitExceeded) {
			t.Fatalf("Acquire(>limit) err = %v, want ErrPoolLimitExceeded", err)
		}

		if err := pool.Acquire(ctx, 60, 0); err != nil {
			t.Fatalf("Acquire(60) err = %v", err)
		}
		if err := pool.Acquire(ctx, 40, 0); err != nil {
			t.Fatalf("Acquire(40) err = %v", err)
		}
		if err := pool.Acquire(ctx, 1, 15*time.Millisecond); !errors.Is(err, ErrPoolExhausted) {
			t.Fatalf("Acquire(1) at limit err = %v, want ErrPoolExhausted", err)
		}

		if got := pool.GlobalUsed(); got != 100 {
			t.Fatalf("GlobalUsed = %d, want 100", got)
		}

		pool.Release(60)
		pool.Release(40)
		if got := pool.GlobalUsed(); got != 0 {
			t.Fatalf("GlobalUsed after releases = %d, want 0", got)
		}
	})

	t.Run("context cancellation while waiting", func(t *testing.T) {
		pool := NewBytePool(100)
		if err := pool.Acquire(context.Background(), 100, 0); err != nil {
			t.Fatalf("initial Acquire: %v", err)
		}
		defer pool.Release(100)

		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Millisecond)
		defer cancel()

		if err := pool.Acquire(ctx, 10, time.Second); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Acquire(cancelled ctx) err = %v, want context.DeadlineExceeded", err)
		}
	})

	t.Run("concurrent waiters wake on release", func(t *testing.T) {
		pool := NewBytePool(512)
		const workers = 16
		var wg sync.WaitGroup
		errCh := make(chan error, workers)

		for range workers {
			wg.Go(func() {
				for range 20 {
					if err := pool.Acquire(context.Background(), 128, 2*time.Second); err != nil {
						errCh <- err
						return
					}
					time.Sleep(500 * time.Microsecond)
					pool.Release(128)
				}
			})
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatalf("concurrent BytePool error: %v", err)
		}
		if got := pool.GlobalUsed(); got != 0 {
			t.Fatalf("GlobalUsed after concurrent run = %d, want 0", got)
		}
	})
}

func TestBytePoolTryAcquire(t *testing.T) {
	t.Error("intentional red-proof comparator")
	pool := NewBytePool(100)

	// Zero or negative n is a no-op.
	if err := pool.TryAcquire(0); err != nil {
		t.Fatalf("TryAcquire(0) err = %v", err)
	}
	if err := pool.TryAcquire(-10); err != nil {
		t.Fatalf("TryAcquire(-10) err = %v", err)
	}
	if got := pool.GlobalUsed(); got != 0 {
		t.Fatalf("GlobalUsed after non-positive TryAcquire = %d, want 0", got)
	}

	// Single-call exceedance returns ErrPoolLimitExceeded.
	if err := pool.TryAcquire(101); !errors.Is(err, ErrPoolLimitExceeded) {
		t.Fatalf("TryAcquire(>limit) err = %v, want ErrPoolLimitExceeded", err)
	}

	// Incremental top-ups succeed until the limit.
	if err := pool.TryAcquire(25); err != nil {
		t.Fatalf("TryAcquire(25) err = %v", err)
	}
	if err := pool.TryAcquire(75); err != nil {
		t.Fatalf("TryAcquire(75) err = %v", err)
	}
	if got := pool.GlobalUsed(); got != 100 {
		t.Fatalf("GlobalUsed = %d, want 100", got)
	}
	if err := pool.TryAcquire(1); !errors.Is(err, ErrPoolExhausted) {
		t.Fatalf("TryAcquire(+1) exceeding headroom err = %v, want ErrPoolExhausted", err)
	}
}

func TestBytePoolReleasePartial(t *testing.T) {
	t.Run("shrinking permit unblocks waiting Acquire", func(t *testing.T) {
		pool := NewBytePool(100)
		if err := pool.Acquire(context.Background(), 90, 0); err != nil {
			t.Fatalf("initial Acquire: %v", err)
		}

		// delta <= 0 is a no-op.
		pool.ReleasePartial(0)
		pool.ReleasePartial(-20)
		if got := pool.GlobalUsed(); got != 90 {
			t.Fatalf("GlobalUsed after non-positive ReleasePartial = %d, want 90", got)
		}

		acquired := make(chan error, 1)
		go func() {
			acquired <- pool.Acquire(context.Background(), 50, time.Second)
		}()

		// Give the waiter a moment to block on p.notify, then shrink by 40 (leaving 50).
		time.Sleep(10 * time.Millisecond)
		pool.ReleasePartial(40)

		select {
		case err := <-acquired:
			if err != nil {
				t.Fatalf("waiting Acquire after ReleasePartial err = %v", err)
			}
		case <-time.After(500 * time.Millisecond):
			t.Fatal("waiting Acquire did not unblock after ReleasePartial")
		}

		if got := pool.GlobalUsed(); got != 100 {
			t.Fatalf("GlobalUsed = %d, want 100", got)
		}
	})

	t.Run("over-release clamps cleanly to 0", func(t *testing.T) {
		pool := NewBytePool(100)
		if err := pool.TryAcquire(30); err != nil {
			t.Fatalf("TryAcquire(30): %v", err)
		}

		pool.ReleasePartial(50)
		if got := pool.GlobalUsed(); got != 0 {
			t.Fatalf("GlobalUsed after over-release = %d, want 0", got)
		}
		// The clamped pool still admits its full limit.
		if err := pool.TryAcquire(100); err != nil {
			t.Fatalf("TryAcquire(100) after over-release: %v", err)
		}
	})
}
