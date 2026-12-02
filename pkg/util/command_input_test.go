package util

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestBinarySnapshotFieldsAndSeekBoundaries(t *testing.T) {
	b := NewSliceBuffer([]byte{1, 2, 3, 4, 5, 6, 7, 8})
	require.EqualValues(t, 0x0807060504030201, b.ReadUint64())
	require.PanicsWithValue(t, io.EOF, func() { b.ReadUint16() })
	require.EqualValues(t, 0, b.MustSeek(-8, io.SeekCurrent))
	require.EqualValues(t, 0x04030201, b.ReadUint32())
	require.EqualValues(t, 0x070605, b.ReadUint24())
	require.EqualValues(t, 8, b.MustReadByte())
	require.PanicsWithValue(t, io.EOF, func() { b.MustReadByte() })
	b.MustSeek(-2, io.SeekEnd)
	require.EqualValues(t, 0x0807, b.ReadUint16())
	b.MustSeek(2, io.SeekStart)
	bs, err := b.Slice1(8)
	require.Nil(t, bs)
	require.ErrorIs(t, err, io.EOF)
	bs, err = b.Slice1(3)
	require.NoError(t, err)
	require.Equal(t, []byte{3, 4, 5}, bs)
	buf := make([]byte, 9)
	require.Equal(t, 3, b.Read(buf))
	require.Equal(t, []byte{6, 7, 8}, buf[:3])
	n, err := b.Read1(nil)
	require.NoError(t, err)
	require.Zero(t, n)
	require.PanicsWithValue(t, io.EOF, func() { b.Read(buf) })
	for _, pos := range []struct {
		n      int64
		whence int
	}{{-1, io.SeekStart}, {1 << 31, io.SeekStart}, {0, 99}} {
		require.Panics(t, func() { b.MustSeek(pos.n, pos.whence) })
	}
}
func TestControlRetriesPreserveExitCause(t *testing.T) {
	for _, tc := range []struct {
		name  string
		retry func(context.Context, func() error, int, time.Duration) error
	}{
		{"linear", func(c context.Context, fn func() error, n int, d time.Duration) error {
			return RetryLinearJitter(c, fn, n, d, 0)
		}},
		{"exponential", func(c context.Context, fn func() error, n int, d time.Duration) error {
			return RetryExponential(c, fn, uint(n), d)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			failure := errors.New("unavailable")
			attempts := 0
			require.NoError(t, tc.retry(context.Background(), func() error {
				attempts++
				if attempts < 3 {
					return failure
				}
				return nil
			}, 5, time.Millisecond))
			require.Equal(t, 3, attempts)
			for _, cause := range []error{context.Canceled, context.DeadlineExceeded, failure} {
				attempts = 0
				require.ErrorIs(t, tc.retry(context.Background(), func() error { attempts++; return cause }, 3, 0), cause)
				if cause == failure {
					require.Equal(t, 3, attempts)
				} else {
					require.Equal(t, 1, attempts)
				}
			}
			ctx, cancel := context.WithCancel(context.Background())
			require.ErrorIs(t, tc.retry(ctx, func() error { cancel(); return failure }, 3, time.Hour), context.Canceled)
		})
	}
}

func TestShutdownWaitsForHookOrDeadline(t *testing.T) {
	for _, tc := range []struct {
		name string
		stop func(func(), time.Duration)
	}{
		{"timeout", StopWithTimeout}, {"ctx", func(stop func(), d time.Duration) {
			ctx, cancel := context.WithTimeout(context.Background(), d)
			defer cancel()
			StopWithCtx(ctx, stop)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			complete := make(chan struct{})
			tc.stop(func() { close(complete) }, time.Second)
			select {
			case <-complete:
			default:
				t.Fatal("returned before shutdown completed")
			}
			release, finished := make(chan struct{}), make(chan struct{})
			tc.stop(func() { defer close(finished); <-release }, 10*time.Millisecond)
			close(release)
			select {
			case <-finished:
			case <-time.After(time.Second):
				t.Fatal("hook remained active")
			}
			tc.stop(func() { panic("shutdown hook failed") }, time.Second)
		})
	}
}
func TestRecoveryRetainsOperationAndShutdownErrors(t *testing.T) {
	operation, stop := errors.New("output unavailable"), errors.New("stop command")
	call := func(cause interface{}) (err error) {
		defer Xrecover(&err, stop)
		if e, ok := cause.(error); ok {
			PanicIfErr(e, context.Canceled)
		} else {
			panic(cause)
		}
		return nil
	}
	err := call(operation)
	require.ErrorIs(t, err, operation)
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, err, stop)
	err = call("reader failed")
	require.ErrorIs(t, err, stop)
	require.ErrorContains(t, err, "reader failed")
}

func TestOutputFailureStopsRemainingBatchSteps(t *testing.T) {
	exec := OpenCircuitExec{}
	cause := errors.New("flush rejected")
	var completed []string
	for _, step := range []string{"queue", "flush", "receive", "checkpoint"} {
		err := exec.Do(func() error {
			completed = append(completed, step)
			if step == "flush" {
				return cause
			}
			return nil
		})
		if step == "queue" {
			require.NoError(t, err)
		} else {
			require.ErrorIs(t, err, cause)
		}
	}
	require.Equal(t, []string{"queue", "flush"}, completed)
}

func TestScheduledProbeReturnsAfterCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	called := make(chan error, 1)
	CronWithCtx(ctx, time.Millisecond, func(c context.Context) {
		select {
		case called <- c.Err():
		default:
		}
		cancel()
	})
	select {
	case got := <-called:
		require.NoError(t, got)
	case <-time.After(time.Second):
		t.Fatal("probe never executed")
	}
	<-ctx.Done()
	attempts := 0
	cause := errors.New("cannot read owner")
	require.ErrorIs(t, Retry(func() error { attempts++; return cause }, 3), cause)
	require.Equal(t, 3, attempts)
}
