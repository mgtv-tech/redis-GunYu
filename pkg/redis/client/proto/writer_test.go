package proto

import (
	"bytes"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type flushErrorWriter struct {
	err error
}

func (w flushErrorWriter) Write([]byte) (int, error) {
	return 0, w.err
}

func TestWriterEncodesBinaryAndIntegerArgs(t *testing.T) {
	args := []interface{}{"SET", []byte{'k', 0}, int64(-7)}
	t.Run("wire_bytes", func(t *testing.T) {
		const want = "*3\r\n$3\r\nSET\r\n$2\r\nk\x00\r\n$2\r\n-7\r\n"
		var wire bytes.Buffer
		writer := NewWriter(&wire, 4096)
		require.NoError(t, writer.WriteArgs(args))
		require.NoError(t, writer.Flush())
		assert.Equal(t, want, wire.String())
	})

	t.Run("flush_error", func(t *testing.T) {
		errWrite := errors.New("injected writer error")
		writer := NewWriter(flushErrorWriter{err: errWrite}, 4096)
		require.NoError(t, writer.WriteArgs(args))
		assert.ErrorIs(t, writer.Flush(), errWrite)
	})
}
