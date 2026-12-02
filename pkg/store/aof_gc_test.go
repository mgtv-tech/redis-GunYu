package store

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/mgtv-tech/redis-GunYu/config"
	usync "github.com/mgtv-tech/redis-GunYu/pkg/sync"
	"github.com/stretchr/testify/require"
)

// Pause the pump after it delivers the old segment's bytes, before it can
// advance to a successor and release its old reference.
type pauseAofPumpAfterWrite struct {
	io.WriteCloser
	written chan int
	release chan struct{}
}

func (p *pauseAofPumpAfterWrite) Write(data []byte) (int, error) {
	n, err := p.WriteCloser.Write(data)
	if err == nil {
		p.written <- n
		<-p.release
	}
	return n, err
}

func (p *pauseAofPumpAfterWrite) Close() error {
	defer close(p.release)
	return p.WriteCloser.Close()
}

// lastSeg is queried by the disk reader after it reaches EOF.
type aofTailWaitProbe struct {
	aofStorer
	eof chan struct{}
}

func (p *aofTailWaitProbe) lastSeg() int64 {
	select {
	case p.eof <- struct{}{}:
	default:
	}
	return p.aofStorer.lastSeg()
}

func TestDiskAofReaderPinsSegmentUntilRelease(t *testing.T) {
	const maxPayloadBytes int64 = 6
	const deadline = 3 * time.Second
	open := func(t *testing.T) (*Storer, string) {
		t.Helper()
		base := t.TempDir()
		dir := filepath.Join(base, "r1")
		require.NoError(t, os.Mkdir(dir, 0700))
		writeTestAofSegment(t, dir, 100, "abc")
		s := NewStorer("t", base, maxPayloadBytes, 4096, config.FlushPolicy{})
		t.Cleanup(func() { _ = s.Close() })
		require.NoError(t, s.SetRunId("r1"))
		return s, dir
	}
	await := func(t *testing.T, done <-chan struct{}, description string) {
		t.Helper()
		timer := time.NewTimer(deadline)
		defer timer.Stop()
		select {
		case <-done:
		case <-timer.C:
			t.Fatalf("timeout waiting for %s", description)
		}
	}
	start := func(t *testing.T, rd *Reader) (usync.WaitCloser, <-chan struct{}) {
		t.Helper()
		wait := usync.NewWaitCloser(nil)
		rd.Start(wait)
		done := make(chan struct{})
		go func() {
			wait.WgWait()
			// The inner wait closes after the file and its reference are released.
			<-rd.aof.wait.Done()
			close(done)
		}()
		t.Cleanup(func() {
			rd.Close()
			wait.Close(nil)
			await(t, done, "reader cleanup")
		})
		return wait, done
	}

	t.Run("old_segment_survives_gc_until_reader_closes", func(t *testing.T) {
		s, dir := open(t)
		old := s.getDataSet().FindAof(100)
		require.NotNil(t, old)
		// B2 covers the CRC-enabled open path. This test targets reader
		// references and GC using the same on-disk segment fixture.
		rd, err := s.GetReader(100, false)
		require.NoError(t, err)
		require.True(t, rd.IsAof())
		pause := &pauseAofPumpAfterWrite{
			WriteCloser: rd.aof.writer,
			written:     make(chan int, 1),
			release:     make(chan struct{}),
		}
		rd.aof.writer = pause
		wait, done := start(t, rd)
		timer := time.NewTimer(deadline)
		defer timer.Stop()
		select {
		case n := <-pause.written:
			require.Equal(t, 3, n)
		case <-timer.C:
			t.Fatal("reader did not deliver the old segment")
		}
		require.EqualValues(t, 1, old.Ref())

		// Create the successor with an independent writer. Add only its
		// on-disk metadata to the live dataset to keep the old reader attached.
		writeTestAofSegment(t, dir, 103, "DEF789")
		scanned := s.initDataSet()
		require.NotNil(t, scanned)
		newest := scanned.FindAof(103)
		require.NotNil(t, newest)
		require.EqualValues(t, 0, newest.Ref())
		s.getDataSet().AppendAof(newest)
		total := old.Size() + newest.Size()
		t.Logf("before GC: payload=%d budget=%d old refs=%d", total, maxPayloadBytes, old.Ref())
		require.Greater(t, total, maxPayloadBytes)
		require.EqualValues(t, 1, old.Ref())

		s.gcLog()
		oldPath := aofFilePath(dir, 100)
		_, err = os.Stat(oldPath)
		require.NoError(t, err, "GC removed the pinned segment")
		require.EqualValues(t, 1, old.Ref())
		buf := make([]byte, 3)
		_, err = io.ReadFull(rd.IoReader(), buf)
		require.NoError(t, err)
		require.Equal(t, "abc", string(buf))
		t.Logf("pinned segment survived GC and read %q", buf)

		rd.Close()
		wait.Close(nil)
		await(t, done, "reader exit and close callback")
		require.EqualValues(t, 0, old.Ref())
		s.gcLog()
		_, err = os.Stat(oldPath)
		require.ErrorIs(t, err, os.ErrNotExist, "GC kept the unpinned segment")
		left, right := s.GetOffsetRange()
		t.Logf("after release and GC: old refs=%d range=[%d,%d]", old.Ref(), left, right)
		require.EqualValues(t, 103, left)
		require.EqualValues(t, 109, right)
		checkDiskAofResume(t, s, 103, "DEF789", false)
	})

	t.Run("cancel_while_waiting_for_next_segment", func(t *testing.T) {
		s, _ := open(t)
		old := s.getDataSet().FindAof(100)
		require.NotNil(t, old)
		rd, err := s.GetReader(103, false)
		require.NoError(t, err)
		require.True(t, rd.IsAof())
		probe := &aofTailWaitProbe{aofStorer: rd.aof.aof, eof: make(chan struct{}, 1)}
		rd.aof.aof = probe
		wait, done := start(t, rd)
		readDone := make(chan struct{})
		var n int
		var readErr error
		go func() {
			defer close(readDone)
			n, readErr = io.ReadFull(rd.IoReader(), make([]byte, 1))
		}()
		t.Cleanup(func() {
			rd.Close()
			await(t, readDone, "tail read cleanup")
		})
		await(t, probe.eof, "reader reaching EOF with no successor")
		require.EqualValues(t, 1, old.Ref())
		select {
		case <-readDone:
			t.Fatalf("tail read returned before cancellation: n=%d err=%v", n, readErr)
		default:
		}

		wait.Close(context.Canceled)
		await(t, readDone, "tail read after cancellation")
		await(t, done, "reader exit and close callback after cancellation")
		t.Logf("cancelled at offset 103: read=%d err=%v old refs=%d", n, readErr, old.Ref())
		require.Zero(t, n)
		require.ErrorIs(t, readErr, io.EOF)
		require.EqualValues(t, 0, old.Ref())
	})
}
