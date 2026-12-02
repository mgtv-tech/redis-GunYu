//go:build darwin || linux

package store

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestOpenSnapshotSurvivesAtomicReplacement(t *testing.T) {
	dir := t.TempDir()
	name := filepath.Join(dir, "snapshot.rdb")
	next := filepath.Join(dir, "replacement.rdb")
	require.NoError(t, os.WriteFile(name, []byte("old snapshot"), 0600))
	var old, new bytes.Buffer
	first, err := NewRdbReaderFromFile(newNopWriteCloser(&old), name, false)
	require.NoError(t, err)
	defer first.Close()
	require.NoError(t, os.WriteFile(next, []byte("second snapshot"), 0600))
	require.NoError(t, os.Rename(next, name))
	second, err := NewRdbReaderFromFile(newNopWriteCloser(&new), name, false)
	require.NoError(t, err)
	defer second.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	first.Start()
	second.Start()
	require.NoError(t, first.Wait(ctx))
	require.NoError(t, second.Wait(ctx))
	require.NoError(t, ctx.Err())
	require.Equal(t, "old snapshot", old.String())
	require.Equal(t, "second snapshot", new.String())
}
