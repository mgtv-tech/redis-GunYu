package proto

import (
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMetadataFrameFailureAndReaderReset(t *testing.T) {
	for _, wire := range []string{"|1\r\n+name\r\n", "|-2\r\n", "|x\r\n"} {
		r := NewReader(strings.NewReader(wire), 32)
		_, err := r.PeekReplyType()
		require.Error(t, err)
		r.Reset(strings.NewReader(wire))
		_, err = r.ReadLine()
		require.Error(t, err)
		r.Reset(strings.NewReader("$2\r\nok\r\n"))
		b, err := r.Peek(1)
		require.NoError(t, err)
		require.Equal(t, []byte("$"), b)
		require.Equal(t, r.Buffered(), r.BufioReader().Buffered())
		v, err := r.ReadString()
		require.NoError(t, err)
		require.Equal(t, "ok", v)
		_, err = r.PeekReplyType()
		require.ErrorIs(t, err, io.EOF)
	}
	for _, wire := range []string{"?value\r\n", "#x\r\n", "$x\r\n", "=x\r\n", "*x\r\n", "*1\r\n?bad\r\n", "*-2\r\n"} {
		r := NewReader(strings.NewReader(wire), 32)
		_, err := r.ReadReply()
		require.Error(t, err, wire)
	}
	r := NewReader(strings.NewReader(""), 32)
	require.Error(t, r.Discard(nil))
}
