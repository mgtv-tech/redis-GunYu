package proto

import (
	"errors"
	"io"
	"math"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	"github.com/stretchr/testify/require"
)

func verifyTypedFrame[T any](t *testing.T, read func(*Reader) (T, error), frame string, want T, wantError string) {
	t.Helper()
	r := NewReader(strings.NewReader(frame+"+next\r\n"), 16)
	got, err := read(r)
	if wantError != "" {
		require.ErrorContains(t, err, wantError)
	} else {
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	next, err := r.ReadReply()
	require.NoError(t, err)
	require.Equal(t, "next", next)
}

func TestTypedReplyStream(t *testing.T) {
	for _, wire := range []string{":-42\r\n", "+-42\r\n", "$3\r\n-42\r\n", "(-42\r\n"} {
		verifyTypedFrame(t, (*Reader).ReadInt, wire, int64(-42), "")
	}
	for _, wire := range []string{":42\r\n", "+42\r\n", "$2\r\n42\r\n", "(42\r\n"} {
		verifyTypedFrame(t, (*Reader).ReadUint, wire, uint64(42), "")
	}
	for _, wire := range []string{",1.25\r\n", "+1.25\r\n", "$4\r\n1.25\r\n"} {
		verifyTypedFrame(t, (*Reader).ReadFloat, wire, 1.25, "")
	}
	verifyTypedFrame(t, (*Reader).ReadInt, "(9223372036854775808\r\n", int64(0), "out of range")
	verifyTypedFrame(t, (*Reader).ReadUint, "(18446744073709551616\r\n", uint64(0), "out of range")
	for _, wire := range []string{"(NaN\r\n", "#t\r\n", "_\r\n"} {
		for _, read := range []func(*Reader) error{
			func(r *Reader) error { _, e := r.ReadInt(); return e }, func(r *Reader) error { _, e := r.ReadUint(); return e },
		} {
			r := NewReader(strings.NewReader(wire+"+next\r\n"), 16)
			err := read(r)
			require.Error(t, err)
			if wire == "_\r\n" {
				require.ErrorIs(t, err, common.ErrNil)
			}
			next, err := r.ReadReply()
			require.NoError(t, err)
			require.Equal(t, "next", next)
		}
	}
	verifyTypedFrame(t, (*Reader).ReadString, "=7\r\ntxt:a\x00b\r\n", "a\x00b", "")
	verifyTypedFrame(t, (*Reader).ReadString, "(18446744073709551616\r\n", "18446744073709551616", "")
	verifyTypedFrame(t, (*Reader).ReadString, "(bad\r\n", "", "bigInt")
	verifyTypedFrame(t, (*Reader).ReadString, "*0\r\n", "", "reading string")
	verifyTypedFrame(t, (*Reader).ReadFloat, "_\r\n", 0., common.ErrNil.Error())
	verifyTypedFrame(t, (*Reader).ReadFloat, "#t\r\n", 0., "float reply")
	verifyTypedFrame(t, (*Reader).ReadBool, "#t\r\n", true, "")
	verifyTypedFrame(t, (*Reader).ReadBool, ":0\r\n", false, "")
	verifyTypedFrame(t, (*Reader).ReadBool, "-ERR test\r\n", false, "ERR test")
	verifyTypedFrame(t, (*Reader).ReadSlice, "*2\r\n+first\r\n_\r\n", []interface{}{"first", nil}, "")
	verifyTypedFrame(t, (*Reader).ReadSlice, "_\r\n", []interface{}(nil), "nil reply")
	for _, read := range []func(*Reader) error{
		func(r *Reader) error { _, e := r.ReadInt(); return e }, func(r *Reader) error { _, e := r.ReadUint(); return e }, func(r *Reader) error { _, e := r.ReadFloat(); return e },
	} {
		r := NewReader(strings.NewReader("$3\r\na"), 16)
		require.ErrorIs(t, read(r), io.ErrUnexpectedEOF)
	}
}

func TestTypedAggregateLengths(t *testing.T) {
	for _, tc := range []struct {
		wire  string
		array bool
		count int
		err   string
	}{
		{"*2\r\n", true, 2, ""}, {"~1\r\n", true, 2, "wanted 2"}, {">3\r\n", true, 3, ""}, {"+x\r\n", true, 0, "array/set/push"}, {"_\r\n", true, 0, "nil reply"},
		{"%2\r\n", false, 2, ""}, {"*4\r\n", false, 2, ""}, {"~1\r\n", false, 0, "multiple of 2"}, {"*bad\r\n", false, 0, "invalid syntax"}, {"%3\r\n", false, 2, "wanted 2"}, {":0\r\n", false, 0, "map reply"}, {"_\r\n", false, 0, "nil reply"},
	} {
		r := NewReader(strings.NewReader(tc.wire), 32)
		var err error
		if tc.array {
			err = r.ReadFixedArrayLen(tc.count)
		} else {
			err = r.ReadFixedMapLen(tc.count)
		}
		if tc.err != "" {
			require.ErrorContains(t, err, tc.err)
		} else {
			require.NoError(t, err)
		}
	}
}

func scanValue[T any](t *testing.T, text string, want T) {
	t.Helper()
	var dst T
	require.NoError(t, Scan([]byte(text), &dst))
	require.Equal(t, want, dst)
}

func TestScanWireScalarTypes(t *testing.T) {
	scanValue(t, "-32768", int16(-32768))
	scanValue(t, "-2147483648", int32(math.MinInt32))
	scanValue(t, "-9223372036854775808", int64(math.MinInt64))
	scanValue(t, "15", uint(15))
	scanValue(t, "65535", uint16(math.MaxUint16))
	scanValue(t, "4294967295", uint32(math.MaxUint32))
	scanValue(t, "18446744073709551615", uint64(math.MaxUint64))
	scanValue(t, "0.125", float32(0.125))
	scanValue(t, "1", true)
	scanValue(t, "0", false)
	scanValue(t, "a\x00b", "a\x00b")
	scanValue(t, "a\x00b", []byte("a\x00b"))
	scanValue(t, "\x7f\x00\x00\x01", net.IP{127, 0, 0, 1})
	scanValue(t, "-123", time.Duration(-123))
	scanValue(t, "2024-01-02T03:04:05Z", time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC))
	for _, dst := range []interface{}{new(int16), new(int32), new(int64), new(uint), new(uint16), new(uint32), new(uint64), new(float32), new(time.Duration)} {
		require.ErrorIs(t, Scan([]byte("bad"), dst), strconv.ErrSyntax)
	}
	require.ErrorContains(t, Scan(nil, nil), "Scan(nil)")
	require.ErrorContains(t, Scan(nil, new(struct{})), "can't unmarshal")
	payload := errors.New("binary decoder failed")
	var target binaryReplyTest
	target.err = payload
	require.ErrorIs(t, Scan([]byte("a\x00b"), &target), payload)
	require.Equal(t, "a\x00b", target.seen)
}

type binaryReplyTest struct {
	seen string
	err  error
}

func (b *binaryReplyTest) UnmarshalBinary(p []byte) error { b.seen = string(p); return b.err }

type streamBinaryArg struct{ err error }

func (a streamBinaryArg) MarshalBinary() ([]byte, error) { return []byte{'a', 0, 'b'}, a.err }

func TestTypedRequestEncodingAndWriteErrors(t *testing.T) {
	timestamp := time.Date(2024, 1, 2, 3, 4, 5, 9, time.UTC)
	args := []interface{}{nil, int(-1), int8(-2), int16(-3), int32(-4), int64(-5), uint(1), uint8(2), uint16(3), uint32(4), uint64(math.MaxUint64), float32(-1.25), 2.5, true, false, timestamp, 3 * time.Second, net.IP{127, 0, 0, 1}, streamBinaryArg{}}
	want := []string{"", "-1", "-2", "-3", "-4", "-5", "1", "2", "3", "4", "18446744073709551615", "-1.25", "2.5", "1", "0", "2024-01-02T03:04:05.000000009Z", "3000000000", "\x7f\x00\x00\x01", "a\x00b"}
	var wire strings.Builder
	w := NewWriter(&wire, 16)
	require.NoError(t, w.WriteArgs(args))
	require.NoError(t, w.WriteArgs([]interface{}{"PING"}))
	require.NoError(t, w.Flush())
	r := NewReader(strings.NewReader(wire.String()), 16)
	values, err := common.Strings(r.ReadReply())
	require.NoError(t, err)
	require.Equal(t, want, values)
	values, err = common.Strings(r.ReadReply())
	require.NoError(t, err)
	require.Equal(t, []string{"PING"}, values)
	fail := errors.New("binary encoding failed")
	require.ErrorIs(t, w.WriteArg(streamBinaryArg{fail}), fail)
	require.ErrorContains(t, w.WriteArg(struct{}{}), "can't marshal")
	w = NewWriter(flushErrorWriter{err: io.ErrClosedPipe}, 1)
	require.ErrorIs(t, w.WriteArgs([]interface{}{"PING"}), io.ErrClosedPipe)
	require.ErrorIs(t, w.WriteArgs(nil), io.ErrClosedPipe)
}
