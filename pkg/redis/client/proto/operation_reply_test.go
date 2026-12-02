package proto

import (
	"github.com/stretchr/testify/require"
	"io"
	"strings"
	"testing"
)

func TestReadControlMapThenNextReply(t *testing.T) {
	r := NewReader(strings.NewReader("%3\r\n+owner\r\n+peer-a\r\n+offset\r\n_\r\n+error\r\n-ERR retry\r\n:42\r\n"), 64)
	m, err := r.ReadReply()
	require.NoError(t, err)
	require.Equal(t, map[interface{}]interface{}{"owner": "peer-a", "offset": nil, "error": RedisError("ERR retry")}, m)
	v, err := r.ReadInt()
	require.NoError(t, err)
	require.EqualValues(t, 42, v)
	for _, in := range []string{"%1\r\n", "%1\r\n+key\r\n", "%x\r\n"} {
		r.Reset(strings.NewReader(in))
		_, err := r.ReadReply()
		require.Error(t, err)
	}
	r.Reset(strings.NewReader("*2\r\n%1\r\n+k\r\n$3\r\nval\r\n~1\r\n+done\r\n+OK\r\n"))
	require.NoError(t, r.DiscardNext())
	s, err := r.ReadString()
	require.NoError(t, err)
	require.Equal(t, "OK", s)
	require.ErrorIs(t, r.DiscardNext(), io.EOF)
	for _, in := range []string{"%1\r\n+k\r\n", "*2\r\n:1\r\n", "?2\r\n"} {
		r.Reset(strings.NewReader(in))
		require.Error(t, r.DiscardNext())
	}
}
