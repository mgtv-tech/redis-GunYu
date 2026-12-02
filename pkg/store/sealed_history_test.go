package store

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/stretchr/testify/require"
)

func TestSealedHistoryRejectsInvalidSegmentBeforeResume(t *testing.T) {
	for _, fault := range []string{"absent", "empty", "header", "size", "checksum"} {
		t.Run(fault, func(t *testing.T) {
			base := t.TempDir()
			dir := filepath.Join(base, "history")
			require.NoError(t, EnsureRunIdStore(base, "history"))
			writeTestAofSegment(t, dir, 10, "abcdef")
			path := aofFilePath(dir, 10)
			original, err := os.ReadFile(path)
			require.NoError(t, err)
			s := NewStorer("test", base, -1, 4096, config.FlushPolicy{})
			defer s.Close()
			require.NoError(t, s.SetRunId("history"))
			switch fault {
			case "absent":
				require.NoError(t, os.Remove(path))
			case "empty":
				require.NoError(t, os.Truncate(path, 0))
			case "header":
				require.NoError(t, os.Truncate(path, 3))
			case "size":
				require.NoError(t, os.Truncate(path, int64(len(original)-1)))
			case "checksum":
				b := bytes.Clone(original)
				b[len(b)-1] ^= 1
				require.NoError(t, os.WriteFile(path, b, 0600))
			}
			r, err := s.GetReader(12, true)
			require.Nil(t, r)
			require.Error(t, err)
			plain, err := NewAofReader(path)
			if fault == "absent" {
				require.ErrorIs(t, err, os.ErrNotExist)
			} else {
				require.NoError(t, err)
				e := plain.Verify()
				require.Error(t, e)
				if fault == "header" {
					require.True(t, errors.Is(e, io.EOF))
				}
				require.NoError(t, plain.Close())
			}
			require.NoError(t, os.WriteFile(path, original, 0600))
			checkDiskAofResume(t, s, 12, "cdef", true)
		})
	}
}

func TestSnapshotCatalogExcludesIncompleteFilenames(t *testing.T) {
	for _, name := range []string{"17.rdb", "x_5.rdb", "10_x.rdb", "10_3_2.rdb", "3_4.aof", "-1_2.rdb"} {
		require.False(t, ParseRdbFile(name, true).IsValid(), name)
	}
	require.False(t, ParseRdbFile("17_5.rdb.tmp", false).IsValid())
	f := ParseRdbFile("17_5.rdb.tmp", true)
	require.True(t, f.IsValid())
	require.True(t, f.tmp)
	require.EqualValues(t, 17, f.offset)
	require.EqualValues(t, 5, f.size)
}

func TestHistoryDirectoryLossReturnsWriteErrorAndCanReopen(t *testing.T) {
	base := t.TempDir()
	s := NewStorer("source", base, -1, 4096, config.FlushPolicy{})
	defer s.Close()
	require.NoError(t, s.SetRunId("orders"))
	dir := filepath.Join(base, "orders")
	require.NoError(t, os.Rename(dir, dir+".saved"))
	require.NoError(t, os.WriteFile(dir, []byte("occupied"), 0600))
	_, err := s.GetRdbWriter(bytes.NewReader([]byte("data")), 44, 4)
	require.Error(t, err)
	_, err = s.GetAofWritter(bytes.NewReader([]byte("new")), 44)
	require.Error(t, err)
	require.Error(t, s.DelRunId("orders/nested"))
	require.Equal(t, "orders", s.RunId())
	require.NoError(t, os.Remove(dir))
	require.NoError(t, os.Rename(dir+".saved", dir))
	writeTestAofSegment(t, dir, 44, "new")
	require.NoError(t, s.SetRunId("orders"))
	checkDiskAofResume(t, s, 45, "ew", true)
}
