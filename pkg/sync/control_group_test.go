package sync

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestPeerFailuresReleaseCapacityAndRetainCauses(t *testing.T) {
	pool := NewConGroup(1)
	g := pool.NewGroup(context.Background(), WithCancelIfError(false))
	started, finish := make(chan struct{}), make(chan struct{})
	failed := errors.New("peer rejected handover")
	g.Go(func(context.Context) error { close(started); <-finish; return failed })
	<-started
	require.ErrorIs(t, g.TryGo(func(context.Context) error { t.Error("excess job started"); return nil }), ErrExceedLimit)
	close(finish)
	err := g.Wait()
	require.ErrorIs(t, err, ErrExceedLimit)
	require.ErrorIs(t, err, failed)
	require.Len(t, g.Errors(), 2)
	next := pool.NewGroup(context.Background())
	require.NoError(t, next.TryGo(func(context.Context) error { panic("peer failed") }))
	require.ErrorContains(t, next.Wait(), "peer failed")
	final := pool.NewGroup(context.Background())
	require.NoError(t, final.TryGo(func(context.Context) error { return nil }))
	require.NoError(t, final.Wait())
}

func TestWorkerClosePublishesFirstCauseAndKeepsParentRunning(t *testing.T) {
	parent := NewWaitCloser(nil)
	defer parent.Close(nil)
	for _, child := range []WaitCloser{NewWaitCloserFromParent(parent, nil), NewWaitCloserFromContext(parent.Context(), nil)} {
		cause := errors.New("reject replica")
		child.WgAdd(1)
		go func() { defer child.WgDone(); child.Sleep(time.Hour) }()
		require.True(t, child.Close(cause))
		require.False(t, child.Close(errors.New("late cause")))
		child.WgWait()
		require.ErrorIs(t, child.Error(), cause)
		require.ErrorIs(t, child.Context().Err(), context.Canceled)
		require.False(t, parent.IsClosed())
	}
}

func TestWorkerPanicWakesWaiterWithOriginalFailure(t *testing.T) {
	wait := NewWaitCloser(nil)
	cause := errors.New("replica worker failed")
	SafeGo(func() { panic(cause) }, func(v interface{}) { wait.Close(v.(error)) })
	select {
	case <-wait.Done():
		require.ErrorIs(t, wait.Error(), cause)
	case <-time.After(time.Second):
		t.Fatal("worker panic did not end the wait")
	}
}

func TestWaitCloserPropagatesCauseThroughClosedParent(t *testing.T) {
	for _, cause := range []error{nil, errors.New("leader lost lease")} {
		parent := NewWaitCloser(nil)
		parent.Close(cause)
		called := make(chan error, 2)
		child := NewWaitCloserFromParent(parent, func(err error) { called <- err })
		grandchild := NewWaitCloserFromParent(child, func(err error) { called <- err })
		for i := 0; i < 2; i++ {
			select {
			case err := <-called:
				require.Equal(t, cause, err)
			case <-time.After(time.Second):
				t.Fatal("missing inherited close callback")
			}
		}
		for _, w := range []WaitCloser{child, grandchild} {
			require.True(t, w.IsClosed())
			require.Equal(t, cause, w.Error())
			require.False(t, w.Close(nil))
		}
	}
}

func TestWaitCloserParentAndChildCloseConcurrently(t *testing.T) {
	parent := NewWaitCloser(nil)
	parentErr, childErr := errors.New("parent stopped"), errors.New("child stopped")
	var calls atomic.Int32
	called := make(chan error, 2)
	child := NewWaitCloserFromParent(parent, func(err error) {
		calls.Add(1)
		called <- err
	})
	start, stopped := make(chan struct{}), make(chan bool, 1)
	go func() { <-start; stopped <- child.Close(childErr) }()
	close(start)
	parent.Close(parentErr)
	want := parentErr
	if <-stopped {
		want = childErr
	}
	select {
	case got := <-called:
		require.Equal(t, want, got)
	case <-time.After(time.Second):
		t.Fatal("missing close callback")
	}
	require.Equal(t, want, child.Error())
	require.False(t, child.Close(nil))
	require.EqualValues(t, 1, calls.Load())
}

func TestWaitCloserInheritsContextDeadline(t *testing.T) {
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(10*time.Millisecond))
	defer cancel()
	called := make(chan error, 1)
	child := NewWaitCloserFromContext(ctx, func(err error) { called <- err })
	require.Equal(t, WaitChannel(child.Context().Done()), child.Done())
	select {
	case err := <-called:
		require.ErrorIs(t, err, context.DeadlineExceeded)
	case <-time.After(time.Second):
		t.Fatal("deadline did not close child")
	}
	require.ErrorIs(t, child.Error(), context.DeadlineExceeded)
	require.False(t, child.Close(nil))
}
