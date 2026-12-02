package client

import (
	"net"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	"github.com/stretchr/testify/require"
)

func TestSentinelReconnectSkipsStaleMaster(t *testing.T) {
	old, next := miniredis.RunT(t), miniredis.RunT(t)
	var promoted atomic.Bool
	for _, node := range []*miniredis.Miniredis{old, next} {
		wasMaster := node == old
		node.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
			if !strings.EqualFold(cmd, "info") || len(args) != 1 || args[0] != "replication" {
				return false
			}
			role := "slave"
			if wasMaster != promoted.Load() {
				role = "master"
			}
			p.WriteBulk("role:" + role + "\r\n")
			return true
		})
	}
	sentinel := func(primary, replica string) string {
		s := miniredis.RunT(t)
		h1, p1, err := net.SplitHostPort(primary)
		require.NoError(t, err)
		h2, p2, err := net.SplitHostPort(replica)
		require.NoError(t, err)
		s.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
			if !strings.EqualFold(cmd, "sentinel") || len(args) != 2 || args[1] != "test" {
				return false
			}
			switch args[0] {
			case "get-master-addr-by-name":
				p.WriteLen(2)
				p.WriteBulk(h1)
				p.WriteBulk(p1)
			case "replicas":
				p.WriteLen(1)
				p.WriteLen(6)
				for _, v := range []string{"ip", h2, "port", p2, "flags", "slave"} {
					p.WriteBulk(v)
				}
			default:
				return false
			}
			return true
		})
		return s.Addr()
	}
	stale, fresh := sentinel(old.Addr(), next.Addr()), sentinel(next.Addr(), old.Addr())
	cfg := config.RedisConfig{Type: config.RedisTypeSentinel, Addresses: []string{stale, fresh}, SentinelOptions: &config.RedisSentinelOptions{MasterName: "test"}}
	write := func(node *miniredis.Miniredis, via string, delta int) {
		t.Helper()
		top, err := ResolveSentinel(cfg)
		require.NoError(t, err)
		require.Equal(t, via, top.SentinelAddress)
		require.Equal(t, node.Addr(), top.Master.Address)
		require.Len(t, top.Replicas, 1)
		cli, err := NewRedis(cfg)
		require.NoError(t, err)
		defer cli.Close()
		n, err := common.Int(cli.Do("INCRBY", "count", delta))
		require.NoError(t, err)
		require.Equal(t, delta, n)
	}
	write(old, stale, 3)
	promoted.Store(true)
	write(next, fresh, 4)
	cfg.Addresses = []string{stale}
	_, err := NewRedis(cfg)
	require.ErrorContains(t, err, "expected master")
	v, err := old.Get("count")
	require.NoError(t, err)
	require.Equal(t, "3", v)
	v, err = next.Get("count")
	require.NoError(t, err)
	require.Equal(t, "4", v)
}
