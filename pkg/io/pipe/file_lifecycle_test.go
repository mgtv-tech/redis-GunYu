package pipe

import (
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestFileBufferReclaimsStorageAfterDrainAndClose(t *testing.T) {
	name := filepath.Join(t.TempDir(), "buffer")
	file, err := os.Create(name)
	require.NoError(t, err)
	buf := newFileBuffer(4096, file)
	defer buf.rclose()
	initial := buf.available()
	require.Positive(t, initial)
	data := []byte{0, 255, 17}
	n, err := buf.writeSome(data)
	require.NoError(t, err)
	require.Equal(t, len(data), n)
	require.Equal(t, 3, buf.buffered())
	require.Equal(t, initial-3, buf.available())
	dst := make([]byte, 3)
	n, err = buf.readSome(dst)
	require.NoError(t, err)
	require.Equal(t, 3, n)
	require.Equal(t, data, dst)
	stat, err := file.Stat()
	require.NoError(t, err)
	require.Zero(t, stat.Size())
	require.NoError(t, buf.rclose())
	require.Zero(t, buf.available())
	require.Zero(t, buf.buffered())
	_, err = buf.readSome(dst)
	require.ErrorIs(t, err, io.ErrClosedPipe)
	_, err = buf.writeSome(data)
	require.ErrorIs(t, err, io.ErrClosedPipe)
}
