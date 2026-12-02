package store

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/stretchr/testify/require"
)

func TestReopenDiscardsSnapshotBeforeAofGap(t *testing.T) {
	base := t.TempDir()
	dir := filepath.Join(base, "history")
	require.NoError(t, EnsureRunIdStore(base, "history"))
	require.NoError(t, EnsureRunIdStore(base, "history"))
	writeTestAofSegment(t, dir, 100, "old")
	writeTestAofSegment(t, dir, 109, "tail")
	snapshot := rdbFilePath(dir, 100, 3)
	require.NoError(t, os.WriteFile(snapshot, []byte("old"), 0600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "unfinished.aof"), []byte("not committed"), 0600))
	s := NewStorer("source", base, -1, 4096, config.FlushPolicy{})
	defer s.Close()
	require.False(t, s.IsValidOffset(100))
	require.EqualValues(t, -1, s.LatestOffset())
	pos, err := s.VerifyRunId([]string{"?", "absent", "history"})
	require.NoError(t, err)
	require.EqualValues(t, 113, pos)
	s.gcLog()
	require.NoFileExists(t, snapshot)
	require.NoFileExists(t, aofFilePath(dir, 100))
	require.False(t, s.IsValidOffset(100))
	require.True(t, s.IsValidOffset(109))
	checkDiskAofResume(t, s, 109, "tail", true)
	require.NoError(t, s.SetRunId(""))
	require.Equal(t, "history", s.RunId())
}

func TestRunDirectoryScanUsesNumericOffsets(t *testing.T) {
	base := t.TempDir()
	for _, name := range []string{"old/99", "new/100", "ignored/invalid", "old/0"} {
		require.NoError(t, os.MkdirAll(filepath.Join(base, name), 0700))
	}
	id, err := getLatestRunId(base)
	require.NoError(t, err)
	require.Equal(t, "new", id)
	_, err = getLatestRunId(filepath.Join(base, "missing"))
	require.ErrorIs(t, err, os.ErrNotExist)
	require.NoError(t, os.WriteFile(filepath.Join(base, "regular-file"), nil, 0600))
	_, err = getLatestRunId(base)
	require.Error(t, err)
}

func TestSnapshotFileReaderReturnsSinkFailure(t *testing.T) {
	base := t.TempDir()
	path := filepath.Join(base, "dump.rdb")
	_, err := NewRdbReaderFromFile(newNopWriteCloser(io.Discard), path, false)
	require.ErrorIs(t, err, os.ErrNotExist)
	payload := []byte("sealed snapshot")
	require.NoError(t, os.WriteFile(path, payload, 0600))
	for _, reject := range []bool{false, true} {
		var dest bytes.Buffer
		var sink io.Writer = &dest
		if reject {
			r, w := io.Pipe()
			require.NoError(t, r.Close())
			defer w.Close()
			sink = w
		}
		rd, err := NewRdbReaderFromFile(newNopWriteCloser(sink), path, false)
		require.NoError(t, err)
		require.EqualValues(t, len(payload), rd.Size())
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		rd.Start()
		err = rd.Wait(ctx)
		require.NoError(t, ctx.Err())
		cancel()
		rd.Close()
		if reject {
			require.ErrorIs(t, err, io.ErrClosedPipe)
			require.ErrorContains(t, err, "remains(15)")
		} else {
			require.NoError(t, err)
			require.Equal(t, payload, dest.Bytes())
		}
	}
}

func TestDatasetBoundsWithSnapshotAndSegments(t *testing.T) {
	ds := newDataSet(nil, nil)
	require.False(t, ds.InRange(0))
	require.EqualValues(t, -1, ds.RdbSize())
	require.EqualValues(t, -1, ds.Left())
	r := &dataSetRdb{left: 100, rdbSize: 24}
	ds.SetRdb(r)
	require.EqualValues(t, 24, ds.RdbSize())
	require.EqualValues(t, 100, ds.Left())
	require.True(t, ds.InRange(99))
	require.True(t, ds.InRange(100))
	require.False(t, ds.InRange(101))
	a := &dataSetAof{left: 96, size: 8}
	a.incrSize(8)
	ds.AppendAof(a)
	require.EqualValues(t, 96, ds.Left())
	require.EqualValues(t, 104, ds.Right())
	require.Same(t, a, ds.IndexAof(104))
	require.Nil(t, ds.IndexAof(105))
	ds.Close()
	require.EqualValues(t, 0, r.Ref())
}

func TestRunDirectoryErrorsDoNotReplaceValidHistory(t *testing.T) {
	base := t.TempDir()
	invalid := filepath.Join(base, "regular")
	require.NoError(t, os.WriteFile(invalid, nil, 0600))
	s := NewStorer("fixture", base, 1<<20, 4096, config.FlushPolicy{})
	defer s.Close()
	err := s.SetRunId("regular/child")
	require.Error(t, err)
	require.Empty(t, s.RunId())
	_, err = s.VerifyRunId([]string{"regular/child"})
	require.Error(t, err)
	require.NoError(t, s.SetRunId("valid"))
	writeTestAofSegment(t, filepath.Join(base, "valid"), 17, "abc")
	require.Error(t, s.SetRunId("regular/child"))
	require.Equal(t, "valid", s.RunId())
	require.FileExists(t, aofFilePath(filepath.Join(base, "valid"), 17))
	require.Error(t, s.DelRunId("regular/child"))
	pos, err := s.VerifyRunId([]string{"valid"})
	require.NoError(t, err)
	require.EqualValues(t, 20, pos)
	checkDiskAofResume(t, s, 17, "abc", true)
}
