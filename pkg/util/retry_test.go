package util

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRetryLinearJitterStopsOnCancel(t *testing.T) {
	t.Run("cancel_after_first_error", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		started := make(chan struct{})
		result := make(chan error, 1)
		var calls atomic.Int32
		injected := errors.New("retryable failure")
		go func() {
			result <- RetryLinearJitter(ctx, func() error {
				if calls.Add(1) == 1 {
					close(started)
				}
				return injected
			}, 3, time.Hour, 0)
		}()
		select {
		case <-started:
			cancel()
		case <-time.After(2 * time.Second):
			t.Fatal("retry function never entered")
		}
		select {
		case err := <-result:
			require.ErrorIs(t, err, context.Canceled)
			require.EqualValues(t, 1, calls.Load())
		case <-time.After(2 * time.Second):
			t.Fatal("retry did not return after cancellation")
		}
	})

	t.Run("exhaustion_returns_last_error", func(t *testing.T) {
		failures := []error{errors.New("first failure"), errors.New("last failure")}
		calls := 0
		err := RetryLinearJitter(context.Background(), func() error {
			calls++
			if calls > len(failures) {
				t.Fatalf("unexpected attempt %d", calls)
			}
			return failures[calls-1]
		}, 2, 0, 0)
		require.ErrorIs(t, err, failures[1])
		require.Equal(t, 2, calls)
	})
}
