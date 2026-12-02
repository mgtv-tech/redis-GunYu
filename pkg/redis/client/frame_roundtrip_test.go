package client

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	"github.com/stretchr/testify/require"
)

func TestCommandFramesRoundTrip(t *testing.T) {
	for _, tc := range []struct {
		value Resp
		wire  string
	}{
		{&String{[]byte("OK")}, "+OK\r\n"}, {&Error{[]byte("ERR test")}, "-ERR test\r\n"}, {NewInt(-9000000), ":-9000000\r\n"},
		{NewBulkBytes(nil), "$-1\r\n"}, {NewBulkBytes([]byte{}), "$0\r\n\r\n"}, {NewArray(), "*-1\r\n"},
		{&Array{[]Resp{NewInt(1), NewBulkBytes([]byte("a\x00b"))}}, "*2\r\n:1\r\n$3\r\na\x00b\r\n"},
	} {
		var stream bytes.Buffer
		bw := bufio.NewWriter(&stream)
		require.NoError(t, Encode(bw, tc.value, false))
		require.Empty(t, stream.Bytes())
		MustEncode(bw, &String{[]byte("next")})
		require.Equal(t, tc.wire+"+next\r\n", stream.String())
		br := bufio.NewReader(&stream)
		require.Equal(t, tc.value, MustDecode(br))
		next, err := AsString(Decode(br))
		require.NoError(t, err)
		require.Equal(t, []byte("next"), next)
		got, err := EncodeToString(tc.value)
		require.NoError(t, err)
		require.Equal(t, tc.wire, got)
	}
	r := NewCommand("sEt", []byte("k"), nil, 17, "x")
	cmd, args, err := ParseArgs(MustDecodeFromBytes(MustEncodeToBytes(r)))
	require.NoError(t, err)
	require.Equal(t, "set", cmd)
	require.Equal(t, [][]byte{[]byte("k"), nil, []byte("17"), []byte("x")}, args)
	cmd2, args2, err := ParseArgs(ChangeArgsToResp([]byte(cmd), args))
	require.NoError(t, err)
	require.Equal(t, cmd, cmd2)
	require.Equal(t, args, args2)
	for _, r := range []Resp{NewArray(), NewInt(1), NewCommand(""), &Array{[]Resp{NewInt(1)}}} {
		_, _, err := ParseArgs(r)
		require.Error(t, err)
	}
}

func checkFrameType[T any](t *testing.T, get func(Resp, error) (T, error), frame string, want T) {
	t.Helper()
	got, err := get(DecodeFromBytes([]byte(frame)))
	require.NoError(t, err)
	require.Equal(t, want, got)
	_, err = get(nil, io.ErrUnexpectedEOF)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	_, err = get(nil, nil)
	require.Error(t, err)
}
func TestTypedReplayFrames(t *testing.T) {
	checkFrameType(t, AsString, "+OK\r\n", []byte("OK"))
	checkFrameType(t, AsError, "-ERR x\r\n", []byte("ERR x"))
	checkFrameType(t, AsBulkBytes, "$3\r\na\x00b\r\n", []byte("a\x00b"))
	checkFrameType(t, AsInt, ":-4\r\n", int64(-4))
	checkFrameType(t, AsArray, "*0\r\n", []Resp{})
}

func TestClusterClientQueuedReplies(t *testing.T) {
	s := miniredis.RunT(t)
	// miniredis only implements COMMAND without subcommands.
	s.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
		if strings.EqualFold(cmd, "COMMAND") && len(args) == 3 && strings.EqualFold(args[0], "getkeys") {
			p.WriteLen(1)
			p.WriteBulk(args[2])
			return true
		}
		return false
	})
	cfg := config.RedisConfig{Type: config.RedisTypeCluster, Addresses: []string{s.Addr()}}
	c, err := NewRedis(cfg)
	require.NoError(t, err)
	defer c.Close()
	require.Equal(t, []string{s.Addr()}, c.Addresses())
	require.Equal(t, config.RedisTypeCluster, c.RedisType())
	require.NoError(t, c.Send("SET", "{x}k", "a\x00b"))
	require.NoError(t, c.Send("SELECT", 0))
	require.NoError(t, c.Send("GET", "{x}k"))
	require.NoError(t, c.SendAndFlush("EXISTS", "{x}k"))
	for _, want := range []string{"OK", "OK", "a\x00b"} {
		v, err := c.ReceiveString()
		require.NoError(t, err)
		require.Equal(t, want, v)
	}
	v, err := c.ReceiveBool()
	require.NoError(t, err)
	require.True(t, v)
	require.NoError(t, c.Flush())
	tx := c.NewTxnBatcher()
	require.NoError(t, tx.Put("INCR", "{x}k"))
	_, err = tx.Exec()
	require.Error(t, err)
	after, err := common.String(c.Do("GET", "{x}k"))
	require.NoError(t, err)
	require.Equal(t, "a\x00b", after)
}

type rejectWireWrite struct{ err error }

func (w rejectWireWrite) Write([]byte) (int, error) { return 0, w.err }

func TestReplayEncoderPropagatesWriteFailure(t *testing.T) {
	failure := errors.New("closed destination")
	for _, frame := range []Resp{NewInt(-99), &String{[]byte("OK")}, &Error{[]byte("ERR")}, NewBulkBytes([]byte("value")), NewCommand("GET", "key")} {
		for _, size := range []int{1, 2, 3, 5, 8, 32} {
			err := Encode(bufio.NewWriterSize(rejectWireWrite{failure}, size), frame, true)
			require.ErrorIs(t, err, failure)
		}
	}
}
