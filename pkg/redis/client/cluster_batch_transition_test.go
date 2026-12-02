package client

import (
	"strconv"
	"strings"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	"github.com/stretchr/testify/require"
)

func TestClusterBatchRetainsReplyOrderAcrossSelect(t *testing.T) {
	s := miniredis.RunT(t)
	// miniredis does not implement COMMAND GETKEYS for these reads.
	s.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
		if strings.EqualFold(cmd, "command") && len(args) == 3 && strings.EqualFold(args[0], "getkeys") &&
			(strings.EqualFold(args[1], "exists") || strings.EqualFold(args[1], "get")) {
			p.WriteLen(1)
			p.WriteBulk(args[2])
			return true
		}
		return false
	})
	raw, err := NewRedis(config.RedisConfig{Type: config.RedisTypeCluster, Addresses: []string{s.Addr()}})
	require.NoError(t, err)
	defer raw.Close()
	c := raw.(*ClusterRedis)
	require.NoError(t, c.Send("INCRBY", "account", 3))
	require.NoError(t, c.Send("SELECT", 0))
	require.NoError(t, c.Send("EXISTS", "account"))
	require.NoError(t, c.Send("GET", "account"))
	require.NoError(t, c.Flush())
	n, err := common.Int(c.Receive())
	require.NoError(t, err)
	require.Equal(t, 3, n)
	ok, err := c.ReceiveString()
	require.NoError(t, err)
	require.Equal(t, "OK", ok)
	exists, err := c.ReceiveBool()
	require.NoError(t, err)
	require.True(t, exists)
	v, err := c.ReceiveString()
	require.NoError(t, err)
	require.Equal(t, "3", v)
	for _, pipeline := range []bool{false, true} {
		b := c.NewBatcher(pipeline)
		require.NoError(t, b.Put("INCRBY", "account", 2))
		require.NoError(t, b.Put("GET", "account"))
		var replies []interface{}
		if pipeline {
			require.NoError(t, b.Dispatch())
			replies, err = b.Receive()
		} else {
			replies, err = b.Exec()
		}
		require.NoError(t, err)
		require.Len(t, replies, 2)
		n += 2
		i, err := common.Int(replies[0], nil)
		require.NoError(t, err)
		require.Equal(t, n, i)
		v, err = common.String(replies[1], nil)
		require.NoError(t, err)
		require.Equal(t, strconv.Itoa(n), v)
	}
	txn := c.NewTxnBatcher()
	require.NoError(t, txn.Put("INCRBY", "x{a}", 2))
	require.ErrorIs(t, txn.Put("INCRBY", "y{b}", 4), common.ErrCrossSlots)
	_, err = txn.Exec()
	require.ErrorIs(t, err, common.ErrCrossSlots)
	require.False(t, s.Exists("x{a}"))
	require.False(t, s.Exists("y{b}"))
	checks := 0
	c.IterateNodes(func(addr string, reply interface{}, err error) {
		require.NoError(t, err)
		require.Equal(t, s.Addr(), addr)
		require.Equal(t, "PONG", reply)
		checks++
	}, "PING")
	require.Equal(t, 1, checks)
}
