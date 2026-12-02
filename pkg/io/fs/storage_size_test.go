package file

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestStorageSizeAfterRotationAndRemoval(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "run")
	require.NoError(t, os.Mkdir(dir, 0700))
	older := time.Unix(100, 0)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "old.aof"), []byte("old"), 0600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "new.aof"), []byte("next"), 0600))
	require.NoError(t, os.Chtimes(filepath.Join(dir, "old.aof"), older, older))
	require.NoError(t, os.Chtimes(filepath.Join(dir, "new.aof"), older, older))
	size, stamp, err := GetDirectorySize(root)
	require.NoError(t, err)
	require.EqualValues(t, 7, size)
	require.True(t, older.Equal(stamp))
	require.NoError(t, os.Remove(filepath.Join(dir, "old.aof")))
	newer := older.Add(time.Minute)
	require.NoError(t, os.Chtimes(filepath.Join(dir, "new.aof"), newer, newer))
	size, stamp, err = GetDirectorySize(root)
	require.NoError(t, err)
	require.EqualValues(t, 4, size)
	require.True(t, stamp.After(older))
	_, _, err = GetDirectorySize(filepath.Join(root, "absent"))
	require.ErrorIs(t, err, os.ErrNotExist)
}
