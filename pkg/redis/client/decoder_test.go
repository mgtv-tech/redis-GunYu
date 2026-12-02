package client

import (
	"bufio"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReplayDecoderCountsFrameBytes(t *testing.T) {
	t.Run("consecutive_frames", func(t *testing.T) {
		const wire = ":7\r\n$0\r\n\r\n$-1\r\n"
		decoder := NewDecoder(bufio.NewReader(strings.NewReader(wire)))
		frames := []struct {
			value  Resp
			offset int64
			wire   string
		}{
			{value: &Int{Value: 7}, offset: 4, wire: ":7\r\n"},
			{value: &BulkBytes{Value: []byte{}}, offset: 10, wire: "$0\r\n\r\n"},
			{value: &BulkBytes{Value: nil}, offset: 15, wire: "$-1\r\n"},
		}
		for i, frame := range frames {
			value, offset, err := MustDecodeOpt(decoder)
			require.NoError(t, err, "frame %d decode", i+1)
			assert.Equal(t, frame.value, value, "frame %d type and value", i+1)
			assert.Equal(t, frame.offset, offset, "frame %d cumulative offset", i+1)

			wire, err := EncodeToBytes(value)
			require.NoError(t, err, "frame %d encode", i+1)
			assert.Equal(t, frame.wire, string(wire), "frame %d re-encoded bytes", i+1)
		}
	})

	t.Run("truncated_last_frame", func(t *testing.T) {
		const wire = ":7\r\n$0\r\n\r\n$-1\r"
		decoder := NewDecoder(bufio.NewReader(strings.NewReader(wire)))
		for i := 0; i < 2; i++ {
			_, _, err := MustDecodeOpt(decoder)
			require.NoError(t, err, "complete frame %d", i+1)
		}
		_, _, err := MustDecodeOpt(decoder)
		assert.Error(t, err)
	})
}

func TestIncompleteReplicationFrameNeverReturnsResumeOffset(t *testing.T) {
	for _, wire := range []string{"", "\n", "+OK\n", ":invalid\r\n", "$-2\r\n", "$3\r\nab", "$1\r\nx!!", "*-2\r\n", "*bad\r\n", "*1\r\ninvalid\r\n"} {
		d := NewDecoder(bufio.NewReader(strings.NewReader(":42\r\n" + wire)))
		_, firstOffset, err := MustDecodeOpt(d)
		require.NoError(t, err)
		require.EqualValues(t, 5, firstOffset)
		_, nextOffset, err := MustDecodeOpt(d)
		require.Error(t, err, "frame %q", wire)
		require.EqualValues(t, -1, nextOffset)
	}
	resp, offset, err := MustDecodeOpt(NewDecoder(bufio.NewReader(strings.NewReader("*-1\r\n"))))
	require.NoError(t, err)
	require.Equal(t, &Array{Value: nil}, resp)
	require.EqualValues(t, 5, offset)
}
