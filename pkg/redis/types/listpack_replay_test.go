package types

import (
	"encoding/hex"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestListpackPreservesRedis74ListEntries(t *testing.T) {
	// Packed quicklist node from Redis 7.4.1 DUMP of the events list in
	// the shard snapshot. The widths change, and two adjacent values repeat.
	buf, err := hex.DecodeString("3000000009000701df7f02f1ffef03f2ff7fff04f3ffffff7f05f4ffffff7fffffffff092a012a01856576656e7406ff")
	require.NoError(t, err)
	p := NewListpack(buf)
	require.EqualValues(t, 9, p.NumElements())
	for _, v := range []int64{7, -129, -4097, -32769, 2147483647, -2147483649, 42, 42} {
		require.Equal(t, v, p.NextInteger())
	}
	require.Equal(t, "event", string(p.Next()))
	p.End()
}
