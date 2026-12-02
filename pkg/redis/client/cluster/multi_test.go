package redis

import (
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/stretchr/testify/require"
)

func TestMultiSlotTasksPreserveKeyOrderAndReportShardErrors(t *testing.T) {
	first, second := miniredis.RunT(t), miniredis.RunT(t)
	cluster := newRedirectTestCluster()
	t.Cleanup(cluster.Close)
	assignRouteTestKey(cluster, "{a}:one", newRedirectTestNode(first.Addr()))
	assignRouteTestKey(cluster, "{b}:two", newRedirectTestNode(second.Addr()))

	reply, err := cluster.multiSet("MSET", "{a}:one", "1", "{b}:two", "2", "{a}:three", "3")
	require.NoError(t, err)
	require.Equal(t, "OK", reply)
	require.ElementsMatch(t, []string{"{a}:one", "{a}:three"}, first.Keys())
	require.Equal(t, []string{"{b}:two"}, second.Keys())
	reply, err = cluster.multiGet("MGET", "{b}:two", "{a}:three", "{b}:missing", "{a}:one")
	require.NoError(t, err)
	require.Equal(t, []interface{}{[]byte("2"), []byte("3"), nil, []byte("1")}, reply)

	for _, args := range [][]interface{}{{"unpaired"}, {struct{}{}, "1"}, {"{a}:one", "overwrite", "{unknown}", "2"}} {
		_, err = cluster.multiSet("MSET", args...)
		require.Error(t, err)
	}
	value, err := first.Get("{a}:one")
	require.NoError(t, err)
	require.Equal(t, "1", value)
	for _, key := range []interface{}{struct{}{}, "{unknown}"} {
		_, err = cluster.multiGet("MGET", "{a}:one", key)
		require.Error(t, err)
	}
	second.SetError("ERR shard rejected command")
	_, err = cluster.multiGet("MGET", "{a}:one", "{b}:two")
	require.ErrorContains(t, err, "shard rejected")
	_, err = cluster.multiSet("MSET", "{b}:two", "overwrite")
	require.ErrorContains(t, err, "shard rejected")
}
