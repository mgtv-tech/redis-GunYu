package pipe

import (
	"errors"
	"io"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBufferedTransferAfterWriterStops(t *testing.T) {
	r, w := New()
	defer r.Close()
	capacity, err := w.Available()
	require.NoError(t, err)
	_, err = w.Write([]byte("final"))
	require.NoError(t, err)
	room, err := w.Available()
	require.NoError(t, err)
	require.Equal(t, capacity-5, room)
	cause := errors.New("writer stopped")
	require.NoError(t, w.CloseWithError(cause))
	n, err := r.Buffered()
	require.NoError(t, err)
	require.Equal(t, 5, n)
	_, err = w.Available()
	require.ErrorIs(t, err, cause)
	last := make([]byte, 5)
	_, err = io.ReadFull(r, last)
	require.NoError(t, err)
	require.Equal(t, "final", string(last))
	_, err = r.Buffered()
	require.ErrorIs(t, err, cause)
	r2, w2 := New()
	require.NoError(t, r2.CloseWithError(cause))
	_, err = w2.Available()
	require.ErrorIs(t, err, cause)
	_, err = r2.Buffered()
	require.ErrorIs(t, err, cause)
	w2.Close()
}
