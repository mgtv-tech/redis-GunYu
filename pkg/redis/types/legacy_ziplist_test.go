package types

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLegacyZiplistPreservesWidthTransitions(t *testing.T) {
	long := bytes.Repeat([]byte{'v'}, 260)
	huge := bytes.Repeat([]byte{'z'}, 16384)
	entries := [][]byte{
		{0xfe, 0xff}, {0xc0, 0, 0x80}, {0xf0, 0xff, 0xff, 0x01}, {0xd0, 0xff, 0xff, 0xff, 0x7f},
		{0xe0, 0, 0, 0, 0, 1, 0, 0, 0}, {0xf1}, append([]byte{0x41, 4}, long...), append([]byte{0x80, 0, 0, 0x40, 0}, huge...), {0xfd},
	}
	// The final two entries need a 5-byte previous-entry-length field.
	buf := make([]byte, 10)
	last, n := 0, 0
	for _, data := range entries {
		last = len(buf)
		if n < 254 {
			buf = append(buf, byte(n))
		} else {
			var prev [4]byte
			binary.LittleEndian.PutUint32(prev[:], uint32(n))
			buf = append(buf, 0xfe)
			buf = append(buf, prev[:]...)
		}
		buf = append(buf, data...)
		n = len(buf) - last
	}
	buf = append(buf, 0xff)
	binary.LittleEndian.PutUint32(buf, uint32(len(buf)))
	binary.LittleEndian.PutUint32(buf[4:], uint32(last))
	binary.LittleEndian.PutUint16(buf[8:], uint16(len(entries)))
	z := NewZiplist(buf)
	for _, want := range []string{"-1", "-32768", "131071", "2147483647", "4294967296", "0", string(long), string(huge), "12"} {
		require.Equal(t, want, string(z.Next()))
	}
	require.Nil(t, z.Next())
	require.Nil(t, z.Next())
}
