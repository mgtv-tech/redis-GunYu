package sync

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestCancelWhileSlotIsOwned(t *testing.T) {
	pool := NewConGroup(1)
	running := pool.NewGroup(context.Background())
	release := make(chan struct{})
	running.Go(func(context.Context) error { <-release; return nil })
	defer func() { close(release); require.NoError(t, running.Wait()) }()
	queued := pool.NewGroup(context.Background())
	entered, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		close(entered)
		queued.Go(func(context.Context) error { t.Error("cancelled job acquired occupied slot"); return nil })
	}()
	<-entered
	queued.Cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("cancellation did not release submitter")
	}
	require.ErrorIs(t, queued.Wait(), context.Canceled)
}

func TestWorkerFailureCancelsSibling(t *testing.T) {
	g := NewGroup(context.Background(), WithCancelIfError(true))
	ready := make(chan struct{})
	g.Go(func(ctx context.Context) error {
		close(ready)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
			return errors.New("sibling did not observe cancellation")
		}
	})
	<-ready
	cause := errors.New("replica not available")
	g.Go(func(context.Context) error { return cause })
	err := g.Wait()
	require.ErrorIs(t, err, cause)
	require.ErrorIs(t, err, context.Canceled)
}
