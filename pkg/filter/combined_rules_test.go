package filter

import (
	"testing"

	"github.com/mgtv-tech/redis-GunYu/pkg/redis"
	"github.com/stretchr/testify/require"
)

func TestCombinedScopeKeepsOnlyPermittedPairs(t *testing.T) {
	f := new(RedisKeyFilter)
	f.InsertCmdWhiteList(nil, true)
	f.InsertCmdBlackList(nil, false)
	f.InsertPrefixKeyWhiteList(nil)
	f.InsertPrefixKeyBlackList(nil)
	f.InsertSlotWhiteList(nil)
	f.InsertSlotBlackList(nil)
	require.False(t, f.FilterCmd("SET"))
	f.InsertCmdWhiteList([]string{"mset", "rename", "unlink"}, true)
	f.InsertCmdBlackList([]string{"unlink"}, false)
	f.InsertDbBlackList([]int{4})
	f.InsertPrefixKeyWhiteList([]string{"user:"})
	f.InsertPrefixKeyBlackList([]string{"user:private:"})
	f.InsertSlotWhiteList([][]uint16{{redis.KeyToSlot("{east}")}, {redis.KeyToSlot("{west}")}})
	f.InsertSlotBlackList([][]uint16{{redis.KeyToSlot("{west}")}})
	require.True(t, f.FilterCmd("unlink"))
	require.True(t, f.FilterCmd("set"))
	require.False(t, f.FilterCmd("MSET"))
	require.True(t, f.FilterDb(4))
	require.False(t, f.FilterDb(1))
	args := [][]byte{[]byte("user:{east}"), {0, 255}, []byte("user:private:{east}"), []byte("private"), []byte("user:{west}"), []byte("west"), []byte("admin:{east}"), []byte("admin")}
	got, rejected := f.FilterCmdKey("MSET", args)
	require.False(t, rejected)
	require.Equal(t, args[:2], got)
	_, rejected = f.FilterCmdKey("RENAME", [][]byte{args[0], args[2]})
	require.True(t, rejected)
}
