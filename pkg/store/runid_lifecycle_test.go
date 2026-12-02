package store

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/mgtv-tech/redis-GunYu/config"
	usync "github.com/mgtv-tech/redis-GunYu/pkg/sync"
	"github.com/stretchr/testify/require"
)

func TestRestartSelectsRenamedRunUntilFullSyncReset(t *testing.T) {
	dir := t.TempDir()
	newStore := func() *Storer { return NewStorer("source", dir, 1<<20, 1024, config.FlushPolicy{}) }
	first := newStore()
	require.NoError(t, first.SetRunId("old"))
	payload := []byte("snapshot")
	w, err := first.GetRdbWriter(bytes.NewReader(payload), 420, int64(len(payload)))
	require.NoError(t, err)
	w.Start()
	require.NoError(t, w.Wait(context.Background()))
	w.Close()
	require.NoError(t, first.SetRunId("new"))
	require.NoDirExists(t, filepath.Join(dir, "old"))
	require.NoError(t, first.Close())
	restarted := newStore()
	defer restarted.Close()
	off, err := restarted.VerifyRunId([]string{"?", "", "old", "new"})
	require.NoError(t, err)
	require.EqualValues(t, 420, off)
	r, err := restarted.GetReader(419, false)
	require.NoError(t, err)
	wait := usync.NewWaitCloser(nil)
	r.Start(wait)
	data := make([]byte, len(payload))
	_, err = io.ReadFull(r.IoReader(), data)
	require.NoError(t, err)
	require.Equal(t, payload, data)
	wait.WgWait()
	r.Close()
	wait.Close(nil)
	require.NoError(t, os.Mkdir(filepath.Join(dir, "other"), 0700))
	for _, id := range []string{"", "?", "absent", "new", "new"} {
		require.NoError(t, restarted.DelRunId(id))
	}
	require.DirExists(t, filepath.Join(dir, "other"))
	require.NoDirExists(t, filepath.Join(dir, "new"))
	require.Empty(t, restarted.RunId())
	left, size := restarted.GetRdb()
	require.EqualValues(t, -1, left)
	require.EqualValues(t, -1, size)
}
