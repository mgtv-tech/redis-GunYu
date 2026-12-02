package conn

import (
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/proto"
	"github.com/stretchr/testify/require"
)

func TestStandaloneReplyAfterError(t *testing.T) {
	s := miniredis.RunT(t)
	s.RequireAuth("test-password")
	cfg := config.RedisConfig{Type: config.RedisTypeStandalone, Addresses: []string{s.Addr()}, Password: "test-password"}
	c, err := NewRedisConn(cfg)
	require.NoError(t, err)
	defer c.Close()
	require.Equal(t, cfg.Addresses, config.SliceString(c.Addresses()))
	require.Equal(t, config.RedisTypeStandalone, c.RedisType())
	require.NoError(t, c.Send("SET", "key", "a\x00b"))
	require.NoError(t, c.Send("INCR", "key"))
	require.NoError(t, c.Send("GET", "key"))
	require.NoError(t, c.Flush())
	ok, err := c.ReceiveString()
	require.NoError(t, err)
	require.Equal(t, "OK", ok)
	_, err = c.Receive()
	var re proto.RedisError
	require.ErrorAs(t, err, &re)
	after, err := c.ReceiveString()
	require.NoError(t, err)
	require.Equal(t, "a\x00b", after)
	require.NoError(t, c.SendAndFlush("EXISTS", "key"))
	exists, err := c.ReceiveBool()
	require.NoError(t, err)
	require.True(t, exists)
	wantNodes := 0
	c.IterateNodes(func(addr string, v interface{}, err error) {
		require.Equal(t, s.Addr(), addr)
		require.NoError(t, err)
		require.Equal(t, "PONG", v)
		wantNodes++
	}, "PING")
	require.Equal(t, 1, wantNodes)
	for _, split := range []bool{false, true} {
		b := c.NewBatcher(split)
		for _, key := range []string{"missing", "key"} {
			require.NoError(t, b.Put("GET", key))
		}
		require.Equal(t, 2, b.Len())
		var values []interface{}
		if split {
			require.NoError(t, b.Dispatch())
			values, err = b.Receive()
		} else {
			values, err = b.Exec()
		}
		require.NoError(t, err)
		require.Equal(t, []interface{}{nil, "a\x00b"}, values)
	}
	// A rejected transaction element drains EXEC before the connection is reused.
	tx := c.NewTxnBatcher()
	require.NoError(t, tx.Put("INCR", "key"))
	require.Equal(t, 1, tx.Len())
	_, err = tx.Exec()
	require.ErrorContains(t, err, "exec[0]")
	v, err := common.String(c.Do("GET", "key"))
	require.NoError(t, err)
	require.Equal(t, "a\x00b", v)
	require.NoError(t, c.Close())
	require.NoError(t, c.Close())
	_, err = c.Do("PING")
	require.Error(t, err)
}

func TestStandaloneBatchTransportFailure(t *testing.T) {
	for _, split := range []bool{false, true} {
		s := miniredis.RunT(t)
		cfg := config.RedisConfig{Addresses: []string{s.Addr()}}
		c, err := NewRedisConn(cfg)
		require.NoError(t, err)
		b := c.NewBatcher(split)
		require.NoError(t, b.Put("GET", "key"))
		s.Close()
		if split {
			err = b.Dispatch()
			if err == nil {
				_, err = b.Receive()
			}
		} else {
			_, err = b.Exec()
		}
		require.Error(t, err)
		require.True(t, c.closed.Load())
		require.NoError(t, c.Close())
		require.NoError(t, s.Restart())
		next, err := NewRedisConn(cfg)
		require.NoError(t, err)
		val, err := next.Do("PING")
		require.NoError(t, err)
		require.Equal(t, "PONG", val)
		require.NoError(t, next.Close())
	}
}
