package store

import (
	"context"
	"errors"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/stretchr/testify/require"
)

func TestRotationOpenFailurePreservesSealedPrefix(t *testing.T) {
	for _, tc := range []struct {
		name   string
		policy config.FlushPolicy
	}{
		{"every_write", config.FlushPolicy{EveryWrite: true}},
		{"elapsed", config.FlushPolicy{Duration: time.Hour}},
		{"dirty_bytes", config.FlushPolicy{DirtySize: 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := t.TempDir()
			s := NewStorer("source", base, 1<<20, headerSize+4, tc.policy)
			defer s.Close()
			require.NoError(t, s.SetRunId("r"))
			// Prevent creation of the next segment after the first two chunks.
			collision := aofFilePath(s.dir, 106)
			require.NoError(t, os.Mkdir(collision, 0700))
			w, err := s.GetAofWritter(io.MultiReader(strings.NewReader("abc"), strings.NewReader("DEF"), strings.NewReader("lost")), 100)
			require.NoError(t, err)
			defer w.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			w.Start()
			err = w.Wait(ctx)
			var pathErr *os.PathError
			require.ErrorAs(t, err, &pathErr)
			require.Equal(t, collision, pathErr.Path)
			require.EqualValues(t, 106, w.Right())
			require.NoError(t, os.Remove(collision))
			require.NoError(t, s.Close())
			reopened := NewStorer("source", base, 1<<20, headerSize+4, tc.policy)
			defer reopened.Close()
			require.NoError(t, reopened.SetRunId("r"))
			l, r := reopened.GetOffsetRange()
			require.EqualValues(t, 100, l)
			require.EqualValues(t, 106, r)
			checkDiskAofResume(t, reopened, 102, "cDEF", true)
			// Continue at the accepted byte, then read across the real segment boundary.
			next, err := reopened.GetAofWritter(strings.NewReader("xyz"), 106)
			require.NoError(t, err)
			defer next.Close()
			next.Start()
			require.ErrorIs(t, next.Wait(ctx), io.EOF)
			checkDiskAofResume(t, reopened, 104, "EFxyz", true)
		})
	}
}

func TestAofOpenErrorsKeepBackingFile(t *testing.T) {
	dir := t.TempDir()
	_, err := NewAofReader(aofFilePath(dir, 23))
	require.ErrorIs(t, err, os.ErrNotExist)
	w, err := NewAofWriter("source", aofFilePath(dir, 23), 10, strings.NewReader("abc"), 4096, config.FlushPolicy{})
	require.Nil(t, w)
	require.ErrorIs(t, err, os.ErrNotExist)
	writeTestAofSegment(t, dir, 23, "abc")
	rd, err := NewAofReader(aofFilePath(dir, 23))
	require.NoError(t, err)
	defer rd.Close()
	require.NoError(t, rd.Verify())
	require.NoError(t, rd.file.Close())
	require.True(t, errors.Is(rd.Verify(), os.ErrClosed))
}
