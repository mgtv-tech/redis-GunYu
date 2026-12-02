package proto

import (
	"io"
	"math"
	"math/big"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReaderConsumesExactlyOneReply(t *testing.T) {
	t.Run("consecutive_replies", func(t *testing.T) {
		const wire = "$3\r\nx\x00y\r\n*3\r\n:7\r\n$-1\r\n-ERR bad\r\n+NEXT\r\n"
		reader := NewReader(iotest.OneByteReader(strings.NewReader(wire)), 4096)
		want := []interface{}{
			"x\x00y",
			[]interface{}{int64(7), nil, RedisError("ERR bad")},
			"NEXT",
		}
		for i, expected := range want {
			reply, err := reader.ReadReply()
			require.NoError(t, err, "reply %d", i+1)
			assert.Equal(t, expected, reply, "reply %d", i+1)
		}
		reply, err := reader.ReadReply()
		assert.ErrorIs(t, err, io.EOF)
		assert.Nil(t, reply)
	})

	t.Run("resp3_map", func(t *testing.T) {
		reader := NewReader(iotest.OneByteReader(strings.NewReader("%1\r\n+active\r\n#t\r\n")), 4096)
		reply, err := reader.ReadReply()
		require.NoError(t, err)
		assert.Equal(t, map[interface{}]interface{}{"active": true}, reply)
	})

	t.Run("truncated_bulk", func(t *testing.T) {
		reader := NewReader(iotest.OneByteReader(strings.NewReader("$4\r\nxx")), 4096)
		_, err := reader.ReadReply()
		assert.ErrorIs(t, err, io.ErrUnexpectedEOF)
	})
}

func TestRESP3AttributesAndScalarFrames(t *testing.T) {
	newReader := func(wire string) *Reader {
		return NewReader(iotest.OneByteReader(strings.NewReader(wire)), 16)
	}
	// Log each frame so a failed assertion identifies its position on the wire.
	readFrame := func(t *testing.T, r *Reader, frame int) (interface{}, error) {
		t.Helper()
		reply, err := r.ReadReply()
		t.Logf("frame %d: got %T(%v), err=%v", frame, reply, reply, err)
		return reply, err
	}
	readValue := func(t *testing.T, r *Reader, frame int) interface{} {
		t.Helper()
		reply, err := readFrame(t, r, frame)
		require.NoError(t, err, "frame %d", frame)
		return reply
	}
	checkEnd := func(t *testing.T, r *Reader, frame int) {
		t.Helper()
		require.Equal(t, "NEXT", readValue(t, r, frame))
		reply, err := readFrame(t, r, frame+1)
		require.ErrorIs(t, err, io.EOF)
		require.Nil(t, reply)
	}

	t.Run("attributes_then_reply", func(t *testing.T) {
		const wire = "|1\r\n+meta\r\n*2\r\n:7\r\n$3\r\nxyz\r\n+VALUE\r\n+NEXT\r\n"
		t.Logf("wire=%q", wire)
		for _, peek := range []bool{false, true} {
			t.Logf("peek=%t", peek)
			r := newReader(wire)
			if peek {
				for i := 0; i < 2; i++ {
					kind, err := r.PeekReplyType()
					require.NoError(t, err, "peek %d", i+1)
					require.Equal(t, byte(RespStatus), kind, "peek %d", i+1)
				}
			}
			require.Equal(t, "VALUE", readValue(t, r, 1))
			checkEnd(t, r, 2)
		}
	})

	t.Run("scalar_frames", func(t *testing.T) {
		const wire = ",1.25\r\n,inf\r\n,-inf\r\n,nan\r\n(9223372036854775808\r\n=7\r\ntxt:a\x00b\r\n#f\r\n+NEXT\r\n"
		t.Logf("wire=%q", wire)
		r := newReader(wire)
		require.Equal(t, float64(1.25), readValue(t, r, 1))
		for frame, sign := range []int{1, -1} {
			value := readValue(t, r, frame+2)
			require.IsType(t, float64(0), value)
			require.True(t, math.IsInf(value.(float64), sign), "want infinity with sign %d, got %v", sign, value)
		}
		value := readValue(t, r, 4)
		require.IsType(t, float64(0), value)
		require.True(t, math.IsNaN(value.(float64)), "want NaN, got %v", value)
		number := readValue(t, r, 5)
		require.IsType(t, (*big.Int)(nil), number)
		require.Equal(t, "9223372036854775808", number.(*big.Int).String())
		require.Equal(t, "a\x00b", readValue(t, r, 6))
		require.Equal(t, false, readValue(t, r, 7))
		checkEnd(t, r, 8)
	})

	t.Run("errors_then_next_frame", func(t *testing.T) {
		const wire = "!7\r\nERR bad\r\n(abc\r\n=7\r\ntxtXhey\r\n+NEXT\r\n"
		t.Logf("wire=%q", wire)
		r := newReader(wire)
		reply, err := readFrame(t, r, 1)
		require.Nil(t, reply)
		var blobErr RedisError
		require.ErrorAs(t, err, &blobErr)
		require.Equal(t, RedisError("ERR bad"), blobErr)
		_, err = readFrame(t, r, 2)
		require.ErrorContains(t, err, "can't parse bigInt")
		_, err = readFrame(t, r, 3)
		require.ErrorContains(t, err, "can't parse verbatim")
		checkEnd(t, r, 4)
	})

	t.Run("long_line_and_bad_terminator", func(t *testing.T) {
		longLine := strings.Repeat("x", 40)
		wire := "+" + longLine + "\r\n+bad\n+NEXT\r\n"
		t.Logf("wire=%q", wire)
		r := newReader(wire)
		require.Equal(t, longLine, readValue(t, r, 1))
		_, err := readFrame(t, r, 2)
		require.ErrorContains(t, err, "invalid reply")
		checkEnd(t, r, 3)
	})
}
