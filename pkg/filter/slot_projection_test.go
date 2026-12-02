package filter

import (
	"testing"

	"github.com/mgtv-tech/redis-GunYu/pkg/redis"
	"github.com/stretchr/testify/require"
)

func TestSlotProjectionPreservesCommandOperands(t *testing.T) {
	keep, drop := []byte("user:{allowed}"), []byte("user:{other}")
	a, b := redis.KeyToSlot(string(keep)), redis.KeyToSlot(string(drop))
	require.NotEqual(t, a, b)
	f := &RedisKeyFilter{}
	f.InsertDbBlackList([]int{2, 5})
	require.True(t, f.FilterDb(5))
	require.False(t, f.FilterDb(0))
	require.False(t, f.FilterDb(-1))
	f.InsertSlotWhiteList([][]uint16{{}, {3, 2}, {a}, {b, b}})
	f.InsertSlotBlackList([][]uint16{{1, 2, 3}, {3, 2}, {b}, {b, b}})
	args := [][]byte{keep, []byte("first"), drop, []byte("second")}
	out, reject := f.FilterCmdKey("MSET", args)
	require.False(t, reject)
	require.Equal(t, args[:2], out)
	out, reject = f.FilterCmdKey("UNLINK", [][]byte{drop, keep, keep})
	require.False(t, reject)
	require.Equal(t, [][]byte{keep, keep}, out)
	_, reject = f.FilterCmdKey("EVAL", [][]byte{[]byte("return 1"), []byte("2"), keep, drop})
	require.True(t, reject)
	require.False(t, f.FilterSlot("different:{allowed}"))
	require.True(t, f.FilterSlot("different:{other}"))
}
