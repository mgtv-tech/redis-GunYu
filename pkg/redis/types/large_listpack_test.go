package types

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestListpackLongStringsPreserveFollowingEntry(t *testing.T) {
	for _, size := range []int{130, 4096, 16383, 1 << 21} {
		data := bytes.Repeat([]byte{'q'}, size)
		var tag []byte
		if size < 4096 {
			tag = []byte{0xe0 | byte(size>>8), byte(size)}
		} else {
			tag = []byte{0xf0, 0, 0, 0, 0}
			binary.LittleEndian.PutUint32(tag[1:], uint32(size))
		}
		n := len(tag) + size
		var back []byte
		for k := n; k > 0; k >>= 7 {
			v := byte(k & 127)
			if k >= 128 {
				v |= 128
			}
			back = append([]byte{v}, back...)
		}
		buf := make([]byte, 6)
		buf = append(buf, tag...)
		buf = append(buf, data...)
		buf = append(buf, back...)
		buf = append(buf, 17, 1, 255)
		binary.LittleEndian.PutUint32(buf, uint32(len(buf)))
		binary.LittleEndian.PutUint16(buf[4:], 2)
		lp := NewListpack(buf)
		require.Equal(t, data, lp.Next())
		require.EqualValues(t, 17, lp.NextInteger())
		lp.End()
	}
}
