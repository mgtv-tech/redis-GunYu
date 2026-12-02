package store

import (
	"bytes"
	"context"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/stretchr/testify/require"
)

func TestDatasetClosesOpenSnapshotAndSealedLogHandles(t *testing.T) {
	dir := t.TempDir()
	empty := newDataSet(nil, nil)
	empty.Close()
	empty.CloseAofWriter()
	rw, err := NewRdbWriter("source", strings.NewReader("hello"), dir, 20, 5)
	require.NoError(t, err)
	var out bytes.Buffer
	reader, err := NewRdbReader(newNopWriteCloser(&out), dir, 20, 5, false)
	require.NoError(t, err)
	r := &dataSetRdb{left: 20, rdbSize: 5}
	r.SetWriter(rw)
	r.AddReader(reader)
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	require.NoError(t, rw.Wait(cancelled))
	require.False(t, rw.wait.IsClosed())
	require.NoError(t, reader.Wait(cancelled))
	require.False(t, reader.wait.IsClosed())
	ds := newDataSet(r, nil)
	snapshot := reader.GetReader()
	_, err = snapshot.Stat()
	require.NoError(t, err)
	ds.Close()
	_, err = snapshot.ReadAt(make([]byte, 1), 0)
	require.ErrorIs(t, err, os.ErrClosed)
	require.NoFileExists(t, rdbFilePath(dir, 20, 5))
	r.DelWriter(rw)
	r.DelReader(reader)
	require.Zero(t, r.Ref())
	aw, err := NewAofWriter("source", dir, 20, strings.NewReader("abc"), 4096, config.FlushPolicy{})
	require.NoError(t, err)
	a := &dataSetAof{left: 20}
	a.SetWriter(aw)
	ds = newDataSet(nil, []*dataSetAof{a})
	require.NoError(t, aw.Wait(cancelled))
	require.False(t, aw.wait.IsClosed())
	ds.CloseAofWriter()
	require.True(t, aw.wait.IsClosed())
	a.DelWriter(aw)
	require.Zero(t, a.Ref())
	a.CloseWriter()
}
func TestTemporarySnapshotReaderWaitsForRemainingBytes(t *testing.T) {
	dir := t.TempDir()
	path := rdbFilePath(dir, 21, 5) + ".tmp"
	require.NoError(t, os.WriteFile(path, []byte("ab"), 0600))
	var b bytes.Buffer
	rd, err := NewRdbReader(newNopWriteCloser(&b), dir, 21, 5, true)
	require.NoError(t, err)
	defer rd.Close()
	fd, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0600)
	require.NoError(t, err)
	rd.Start()
	_, err = io.WriteString(fd, "cde")
	require.NoError(t, err)
	require.NoError(t, fd.Close())
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	require.NoError(t, rd.Wait(ctx))
	require.Equal(t, "abcde", b.String())
}
