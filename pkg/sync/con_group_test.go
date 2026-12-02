package sync

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestTryGoReportsRejectedWork(t *testing.T) {
	group := NewConGroup(1).NewGroup(context.Background())
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }

	var completed, rejected atomic.Int32
	t.Cleanup(func() {
		unblock()
		_ = group.Wait()
	})
	group.Go(func(context.Context) error {
		close(entered)
		<-release
		completed.Add(1)
		return nil
	})
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("first task never entered")
	}

	err := group.TryGo(func(context.Context) error {
		rejected.Add(1)
		return nil
	})
	require.ErrorIs(t, err, ErrExceedLimit)
	unblock()
	require.ErrorIs(t, group.Wait(), ErrExceedLimit)
	require.EqualValues(t, 1, completed.Load())
	require.Zero(t, rejected.Load(), "rejected task executed")
}
