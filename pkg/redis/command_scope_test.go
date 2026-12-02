package redis

import (
	"github.com/alicebob/miniredis/v2"
	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/digest"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/stretchr/testify/require"
	"testing"
)

func TestReplicatedHashFieldsStayInSelectedDB(t *testing.T) {
	s := miniredis.RunT(t)
	cli, err := client.NewRedis(config.RedisConfig{Addresses: []string{s.Addr()}})
	require.NoError(t, err)
	defer cli.Close()
	require.NoError(t, SelectDB(cli, 2))
	require.NoError(t, HSet(cli, "root", "a", "1", "b", "2", "keep", "3"))
	require.NoError(t, HDel(cli, "root", "a", "b"))
	fields, err := HGetAll(cli, "root")
	require.NoError(t, err)
	require.Equal(t, []string{"keep", "3"}, fields)
	require.False(t, s.DB(0).Exists("root"))
	require.NoError(t, HDel(cli, "root", "keep"))
	require.False(t, s.DB(2).Exists("root"))
}
func TestSlotHashWithEmptyAndBinaryTags(t *testing.T) {
	for _, tc := range []struct{ key, hash string }{{"plain", "plain"}, {"{}", "{}"}, {"open{", "open{"}, {"user:{a\x00b}:x", "a\x00b"}} {
		require.Equal(t, digest.Crc16(tc.hash)&0x3fff, KeyToSlot(tc.key))
	}
}
