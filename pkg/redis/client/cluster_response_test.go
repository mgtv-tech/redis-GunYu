package client

import (
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/stretchr/testify/require"
)

func TestClusterStatusAndTypedResponsesAfterFlush(t *testing.T) {
	s := miniredis.RunT(t)
	c, err := NewRedisCluster(config.RedisConfig{Addresses: []string{s.Addr()}})
	require.NoError(t, err)
	defer c.Close()
	cluster := c.(*ClusterRedis)
	v, err := cluster.DoWithStringReply("SET", "{p}k", "saved")
	require.NoError(t, err)
	require.Equal(t, "OK", v)
	_, err = cluster.DoWithStringReply("MGET", "{p}k")
	require.ErrorContains(t, err, "not supported")
	// A failed Put taints the open batch until it has been flushed.
	require.Error(t, cluster.Flush())
	_, err = cluster.Receive()
	require.ErrorContains(t, err, "not supported")
	require.NoError(t, cluster.SendAndFlush("SETNX", "{p}new", "1"))
	ok, err := cluster.ReceiveBool()
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, cluster.SendAndFlush("GETDEL", "{p}k"))
	v, err = cluster.ReceiveString()
	require.NoError(t, err)
	require.Equal(t, "saved", v)
	require.NoError(t, cluster.Err())
	require.Equal(t, config.RedisTypeCluster, cluster.RedisType())
	require.Equal(t, []string{s.Addr()}, cluster.Addresses())
}

func TestResponseTypeDiagnosticsForUnknownVersions(t *testing.T) {
	for _, tc := range []struct {
		kind respType
		want string
	}{
		{typeString, "<string>"}, {typeError, "<error>"}, {typeInt, "<int>"}, {typeBulkBytes, "<bulkbytes>"}, {typeArray, "<array>"}, {'%', "<unknown-%>"}, {0, "<unknown-0x00>"},
	} {
		require.Equal(t, tc.want, tc.kind.String())
	}
}
