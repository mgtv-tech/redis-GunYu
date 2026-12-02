package conn

import (
	"github.com/alicebob/miniredis/v2"
	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/stretchr/testify/require"
	"testing"
)

func TestControlClientNamesSelectedEndpointAndReadsFollowingReply(t *testing.T) {
	s := miniredis.RunT(t)
	c, err := NewRedisConn(config.RedisConfig{Addresses: []string{s.Addr()}})
	require.NoError(t, err)
	defer c.Close()
	require.NoError(t, s.Set("balance", "31"))
	seen := 0
	c.IterateNodes(func(addr string, value interface{}, err error) {
		seen++
		require.Equal(t, s.Addr(), addr)
		require.NoError(t, err)
		require.Equal(t, "31", value)
	}, "GET", "balance")
	require.Equal(t, 1, seen)
	require.NoError(t, c.Send("EXISTS", "missing"))
	require.NoError(t, c.Send("GET", "balance"))
	require.NoError(t, c.Flush())
	exists, err := c.ReceiveBool()
	require.NoError(t, err)
	require.False(t, exists)
	value, err := c.ReceiveString()
	require.NoError(t, err)
	require.Equal(t, "31", value)
	require.NoError(t, c.Close())
	_, err = c.Do("PING")
	require.Error(t, err)
}
