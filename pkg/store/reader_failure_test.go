package store

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/mgtv-tech/redis-GunYu/config"
	usync "github.com/mgtv-tech/redis-GunYu/pkg/sync"
	"github.com/stretchr/testify/require"
)

func TestReplayReaderReportsClosedDestinationAndCanReopen(t *testing.T) {
	const offset = 100
	dir := t.TempDir()
	payload := []byte("pending replay")
	path := filepath.Join(dir, "snapshot.rdb")
	require.NoError(t, os.WriteFile(path, payload, 0600))
	writeTestAofSegment(t, dir, offset, string(payload))
	storer := NewStorer("input", dir, 1<<20, 1024, config.FlushPolicy{})
	defer storer.Close()
	for _, kind := range []string{"rdb", "aof"} {
		t.Run(kind, func(t *testing.T) {
			source, dest := io.Pipe()
			rejected := errors.New("destination stopped")
			require.NoError(t, source.CloseWithError(rejected))
			var reader *Reader
			if kind == "rdb" {
				r, err := NewRdbReaderFromFile(dest, path, false)
				require.NoError(t, err)
				reader = NewReader(nil, r, nil, offset, r.Size(), "source")
			} else {
				r, err := NewAofRotateReader(dir, offset, storer, dest, false)
				require.NoError(t, err)
				require.Error(t, r.SeekOffset(offset-1))
				reader = NewReader(nil, nil, r, offset, -1, "source")
			}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			wait := usync.NewWaitCloserFromContext(ctx, nil)
			defer wait.Close(nil)
			reader.Start(wait)
			wait.WgWait()
			require.ErrorIs(t, wait.Error(), rejected)
			if kind == "aof" {
				reopened, err := NewAofReader(aofFilePath(dir, offset))
				require.NoError(t, err)
				require.NoError(t, reopened.Verify())
				require.NoError(t, reopened.Close())
			} else {
				stored, err := os.ReadFile(path)
				require.NoError(t, err)
				require.Equal(t, payload, stored)
			}
		})
	}
}

func TestAofVerificationAfterSegmentIsUnlinkedOrClosed(t *testing.T) {
	dir := t.TempDir()
	writeTestAofSegment(t, dir, 10, "abc")
	path := aofFilePath(dir, 10)
	r, err := NewAofReader(path)
	require.NoError(t, err)
	require.NoError(t, os.Remove(path))
	require.ErrorIs(t, r.Verify(), os.ErrNotExist)
	require.NoError(t, r.Close())
	require.ErrorIs(t, r.Verify(), os.ErrInvalid)
}
