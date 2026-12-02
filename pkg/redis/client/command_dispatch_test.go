package client

import (
	"errors"
	"github.com/stretchr/testify/require"
	"testing"
)

type commandDispatch struct{}

func (commandDispatch) Echo(source interface{}, args ...[]byte) (Resp, error) {
	if len(args) != 1 {
		return nil, errors.New("echo requires one value")
	}
	return NewBulkBytes(args[0]), nil
}
func (commandDispatch) Batch(source interface{}, args [][]byte) (Resp, error) {
	return NewInt(int64(len(args))), nil
}

type badDispatch struct{}

func (badDispatch) Echo([]byte) error { return nil }

type badReturn struct{}

func (badReturn) Echo(interface{}, ...[]byte) int { return 0 }

func TestCommandDispatchReportsRejectedFrameAndAcceptsNext(t *testing.T) {
	for _, invalid := range []interface{}{nil, badDispatch{}, badReturn{}} {
		tbl, err := NewHandlerTable(invalid)
		require.Error(t, err)
		require.Nil(t, tbl)
	}
	handlers := MustHandlerTable(commandDispatch{})
	run := func(raw string) (Resp, error) {
		frame, err := DecodeFromBytes([]byte(raw))
		if err != nil {
			return nil, err
		}
		command, args, err := ParseArgs(frame)
		if err != nil {
			return nil, err
		}
		return handlers[command](nil, args...)
	}
	for _, raw := range []string{"echo\r\n", "echo incomplete", "echo line\n"} {
		_, err := run(raw)
		require.Error(t, err)
	}
	r, err := run("echo  accepted  \r\n")
	value, err := AsBulkBytes(r, err)
	require.NoError(t, err)
	require.Equal(t, []byte("accepted"), value)
	r, err = handlers["batch"]("source", []byte("one"), []byte("two"))
	n, err := AsInt(r, err)
	require.NoError(t, err)
	require.EqualValues(t, 2, n)
}

func TestReplayCommandArgumentsRetainBinaryAndReplyType(t *testing.T) {
	args := []interface{}{"first", []byte{0, 255}, 42, nil}
	cmd, argv, err := ParseArgs(NewCommand("ECHO", args...))
	require.NoError(t, err)
	require.Equal(t, "echo", cmd)
	require.Equal(t, [][]byte{[]byte("first"), {0, 255}, []byte("42"), nil}, argv)
	roundTrip := ChangeArgsToResp([]byte(cmd), argv)
	next, again, err := ParseArgs(roundTrip)
	require.NoError(t, err)
	require.Equal(t, cmd, next)
	require.Equal(t, argv, again)
	for _, tc := range []struct {
		line string
		read func(Resp, error) ([]byte, error)
		want string
	}{{"+OK\r\n", AsString, "OK"}, {"-ERR not accepted\r\n", AsError, "ERR not accepted"}, {"$3\r\nkey\r\n", AsBulkBytes, "key"}} {
		val, err := tc.read(MustDecodeFromBytes([]byte(tc.line)), nil)
		require.NoError(t, err)
		require.Equal(t, tc.want, string(val))
		_, err = tc.read(NewInt(1), nil)
		require.Error(t, err)
		failed := errors.New("read interrupted")
		_, err = tc.read(nil, failed)
		require.ErrorIs(t, err, failed)
	}
	require.Panics(t, func() { MustDecodeFromBytes([]byte("$4\r\ncut")) })
	bad := NewArray()
	bad.AppendInt(1)
	_, _, err = ParseArgs(bad)
	require.Error(t, err)
}
