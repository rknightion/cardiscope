// SPDX-License-Identifier: Apache-2.0

package limit

import (
	"context"
	"errors"
	"fmt"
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
	t.Run("global cap and per-session cap", func(t *testing.T) {
		pool := NewBytePool(100, 60)
		ctx := context.Background()

		if err := pool.Acquire(ctx, "s1", 0, 0); err != nil {
			t.Fatalf("Acquire(0) err = %v", err)
		}
		if err := pool.Acquire(ctx, "s1", -5, 0); err != nil {
			t.Fatalf("Acquire(-5) err = %v", err)
		}

		// Single-call limit exceeded checks.
		if err := pool.Acquire(ctx, "s1", 61, time.Second); !errors.Is(err, ErrPoolLimitExceeded) {
			t.Fatalf("Acquire(>sessionLimit) err = %v, want ErrPoolLimitExceeded", err)
		}
		if err := pool.Acquire(ctx, "s1", 101, time.Second); !errors.Is(err, ErrPoolLimitExceeded) {
			t.Fatalf("Acquire(>globalLimit) err = %v, want ErrPoolLimitExceeded", err)
		}

		// Per-session cap enforcement.
		if err := pool.Acquire(ctx, "s1", 60, 0); err != nil {
			t.Fatalf("Acquire(s1, 60) err = %v", err)
		}
		if err := pool.Acquire(ctx, "s1", 1, 15*time.Millisecond); !errors.Is(err, ErrPoolExhausted) {
			t.Fatalf("Acquire(s1, +1) err = %v, want ErrPoolExhausted", err)
		}

		// Global cap enforcement across sessions.
		if err := pool.Acquire(ctx, "s2", 40, 0); err != nil {
			t.Fatalf("Acquire(s2, 40) err = %v", err)
		}
		if err := pool.Acquire(ctx, "s3", 1, 15*time.Millisecond); !errors.Is(err, ErrPoolExhausted) {
			t.Fatalf("Acquire(s3, 1) at global cap err = %v, want ErrPoolExhausted", err)
		}

		if got := pool.GlobalUsed(); got != 100 {
			t.Fatalf("GlobalUsed = %d, want 100", got)
		}
		if got := pool.SessionUsed("s1"); got != 60 {
			t.Fatalf("SessionUsed(s1) = %d, want 60", got)
		}
		if got := pool.SessionUsed("s2"); got != 40 {
			t.Fatalf("SessionUsed(s2) = %d, want 40", got)
		}

		pool.Release("s1", 60)
		pool.Release("s2", 40)
		if got := pool.GlobalUsed(); got != 0 {
			t.Fatalf("GlobalUsed after releases = %d, want 0", got)
		}
		if got := pool.SessionUsed("s1"); got != 0 {
			t.Fatalf("SessionUsed(s1) after release = %d, want 0", got)
		}
	})

	t.Run("context cancellation while waiting", func(t *testing.T) {
		pool := NewBytePool(100, 100)
		if err := pool.Acquire(context.Background(), "s1", 100, 0); err != nil {
			t.Fatalf("initial Acquire: %v", err)
		}
		defer pool.Release("s1", 100)

		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Millisecond)
		defer cancel()

		if err := pool.Acquire(ctx, "s2", 10, time.Second); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Acquire(cancelled ctx) err = %v, want context.DeadlineExceeded", err)
		}
	})

	t.Run("concurrent waiters wake on release", func(t *testing.T) {
		pool := NewBytePool(512, 256)
		const workers = 16
		var wg sync.WaitGroup
		errCh := make(chan error, workers)

		for i := range workers {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				session := fmt.Sprintf("sess-%d", id%4)
				for range 20 {
					if err := pool.Acquire(context.Background(), session, 128, 2*time.Second); err != nil {
						errCh <- err
						return
					}
					time.Sleep(500 * time.Microsecond)
					pool.Release(session, 128)
				}
			}(i)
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
	pool := NewBytePool(100, 60)

	// Zero or negative n is a no-op.
	if err := pool.TryAcquire("s1", 0); err != nil {
		t.Fatalf("TryAcquire(0) err = %v", err)
	}
	if err := pool.TryAcquire("s1", -10); err != nil {
		t.Fatalf("TryAcquire(-10) err = %v", err)
	}
	if got := pool.GlobalUsed(); got != 0 {
		t.Fatalf("GlobalUsed after non-positive TryAcquire = %d, want 0", got)
	}

	// Single-call exceedance returns ErrPoolLimitExceeded.
	if err := pool.TryAcquire("s1", 61); !errors.Is(err, ErrPoolLimitExceeded) {
		t.Fatalf("TryAcquire(>sessionLimit) err = %v, want ErrPoolLimitExceeded", err)
	}
	if err := pool.TryAcquire("s1", 101); !errors.Is(err, ErrPoolLimitExceeded) {
		t.Fatalf("TryAcquire(>globalLimit) err = %v, want ErrPoolLimitExceeded", err)
	}

	// Incremental top-ups for the same session succeed until per-session cap.
	if err := pool.TryAcquire("s1", 25); err != nil {
		t.Fatalf("TryAcquire(s1, 25) err = %v", err)
	}
	if err := pool.TryAcquire("s1", 35); err != nil {
		t.Fatalf("TryAcquire(s1, 35) err = %v", err)
	}
	if got := pool.SessionUsed("s1"); got != 60 {
		t.Fatalf("SessionUsed(s1) = %d, want 60", got)
	}
	if err := pool.TryAcquire("s1", 1); !errors.Is(err, ErrPoolExhausted) {
		t.Fatalf("TryAcquire(s1, +1) exceeding session headroom err = %v, want ErrPoolExhausted", err)
	}

	// Global headroom exhaustion for another session returns ErrPoolExhausted.
	if err := pool.TryAcquire("s2", 40); err != nil {
		t.Fatalf("TryAcquire(s2, 40) err = %v", err)
	}
	if err := pool.TryAcquire("s3", 1); !errors.Is(err, ErrPoolExhausted) {
		t.Fatalf("TryAcquire(s3, 1) exceeding global headroom err = %v, want ErrPoolExhausted", err)
	}
	if got := pool.GlobalUsed(); got != 100 {
		t.Fatalf("GlobalUsed = %d, want 100", got)
	}
}

func TestBytePoolReleasePartial(t *testing.T) {
	t.Run("shrinking permit unblocks waiting Acquire", func(t *testing.T) {
		pool := NewBytePool(100, 100)
		if err := pool.Acquire(context.Background(), "s1", 90, 0); err != nil {
			t.Fatalf("initial Acquire: %v", err)
		}

		// delta <= 0 is a no-op.
		pool.ReleasePartial("s1", 0)
		pool.ReleasePartial("s1", -20)
		if got := pool.SessionUsed("s1"); got != 90 {
			t.Fatalf("SessionUsed after non-positive ReleasePartial = %d, want 90", got)
		}

		acquired := make(chan error, 1)
		go func() {
			acquired <- pool.Acquire(context.Background(), "s2", 50, time.Second)
		}()

		// Give the waiter a moment to block on p.notify, then shrink s1 by 40 (leaving 50).
		time.Sleep(10 * time.Millisecond)
		pool.ReleasePartial("s1", 40)

		select {
		case err := <-acquired:
			if err != nil {
				t.Fatalf("waiting Acquire after ReleasePartial err = %v", err)
			}
		case <-time.After(500 * time.Millisecond):
			t.Fatal("waiting Acquire did not unblock after ReleasePartial")
		}

		if got := pool.SessionUsed("s1"); got != 50 {
			t.Fatalf("SessionUsed(s1) = %d, want 50", got)
		}
		if got := pool.SessionUsed("s2"); got != 50 {
			t.Fatalf("SessionUsed(s2) = %d, want 50", got)
		}
		if got := pool.GlobalUsed(); got != 100 {
			t.Fatalf("GlobalUsed = %d, want 100", got)
		}
	})

	t.Run("over-release clamps cleanly to 0 and removes session map entry", func(t *testing.T) {
		pool := NewBytePool(100, 100)
		if err := pool.TryAcquire("s1", 30); err != nil {
			t.Fatalf("TryAcquire(s1, 30): %v", err)
		}
		if err := pool.TryAcquire("s2", 40); err != nil {
			t.Fatalf("TryAcquire(s2, 40): %v", err)
		}

		// Over-releasing s1 clamps s1 to 0, removes its map key, and leaves s2 intact.
		pool.ReleasePartial("s1", 50)
		if got := pool.SessionUsed("s1"); got != 0 {
			t.Fatalf("SessionUsed(s1) after over-release = %d, want 0", got)
		}
		if got := pool.GlobalUsed(); got != 40 {
			t.Fatalf("GlobalUsed after s1 over-release = %d, want 40", got)
		}

		pool.mu.Lock()
		_, exists := pool.sessionUsed["s1"]
		pool.mu.Unlock()
		if exists {
			t.Fatal("expected s1 key to be deleted from sessionUsed map after over-release")
		}

		pool.ReleasePartial("s2", 40)
		if got := pool.GlobalUsed(); got != 0 {
			t.Fatalf("GlobalUsed after all releases = %d, want 0", got)
		}
	})
}
