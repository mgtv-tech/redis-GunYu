package redis

import (
	"testing"

	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/stretchr/testify/require"
)

func TestGetSlotDistribution(t *testing.T) {

}

func TestGetClusterSlotDistributionSortsRangesByNode(t *testing.T) {
	fixture := func(t *testing.T, reply interface{}) *fakeRoleRedis {
		t.Helper()
		return &fakeRoleRedis{doFn: func(cmd string, args ...interface{}) (interface{}, error) {
			require.Equal(t, "cluster", cmd)
			require.Equal(t, []interface{}{"slots"}, args)
			return reply, nil
		}}
	}
	t.Run("sorted_primary_and_replica_ranges", func(t *testing.T) {
		primary := []interface{}{[]byte("127.0.0.1"), int64(7000)}
		replica := []interface{}{[]byte("127.0.0.1"), int64(7001)}
		cli := fixture(t, []interface{}{
			[]interface{}{int64(8), int64(15), primary},
			[]interface{}{int64(0), int64(7), primary, replica},
		})
		ranges, all, err := GetClusterSlotDistribution(cli)
		require.NoError(t, err)
		require.Equal(t, map[string]*config.RedisSlots{
			"127.0.0.1:7000": {Ranges: []config.RedisSlotRange{{Left: 0, Right: 7}, {Left: 8, Right: 15}}},
			"127.0.0.1:7001": {Ranges: []config.RedisSlotRange{{Left: 0, Right: 7}}},
		}, ranges)
		require.NotNil(t, all)
		require.ElementsMatch(t, []config.RedisSlotRange{{Left: 0, Right: 7}, {Left: 8, Right: 15}}, all.Ranges)
	})
	t.Run("invalid_outer_reply", func(t *testing.T) {
		ranges, all, err := GetClusterSlotDistribution(fixture(t, "not an array"))
		require.ErrorContains(t, err, "invalid result")
		require.Nil(t, ranges)
		require.Nil(t, all)
	})
}
