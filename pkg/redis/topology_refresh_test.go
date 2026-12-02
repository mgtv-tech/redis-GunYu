package redis

import (
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/stretchr/testify/require"
)

func TestTopologyRefreshChangesOnlineOwner(t *testing.T) {
	seed := miniredis.RunT(t)
	other := miniredis.RunT(t)
	var promoted atomic.Bool
	nodes := func() string {
		master, replica := seed.Addr(), other.Addr()
		if promoted.Load() {
			master, replica = replica, master
		}
		return fmt.Sprintf("m %s@17000 master - 0 0 1 connected 0-16383\nr %s@17001 slave m 0 0 1 connected\n", master, replica)
	}
	seed.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
		if strings.EqualFold(cmd, "cluster") && len(args) == 1 && strings.EqualFold(args[0], "nodes") {
			p.WriteBulk(nodes())
			return true
		}
		return false
	})
	cfg := config.RedisConfig{Type: config.RedisTypeCluster, Addresses: []string{seed.Addr()}, Version: "6.2"}
	for _, after := range []bool{false, true} {
		promoted.Store(after)
		require.NoError(t, FixTopology(&cfg))
		master, replica := seed.Addr(), other.Addr()
		if after {
			master, replica = replica, master
		}
		shards := cfg.GetClusterShards()
		require.Len(t, shards, 1)
		require.Equal(t, master, shards[0].Master.Address)
		require.Equal(t, replica, shards[0].Slaves[0].Address)
		for addr, role := range map[string]config.RedisRole{master: config.RedisRoleMaster, replica: config.RedisRoleSlave} {
			selected := ClusterNodeChoose(ParseClusterNode(nodes()), role)
			require.Len(t, selected, 1)
			require.Equal(t, addr, selected[0].Address)
			actual, err := GetRedisRoleOnline(&cfg, addr)
			require.NoError(t, err)
			require.Equal(t, role, actual)
		}
	}
	old := cfg.Clone()
	seed.Close()
	require.Error(t, FixTopology(&cfg))
	require.True(t, cfg.GetClusterShards()[0].CompareTypology(old.GetClusterShards()[0]))
	_, err := GetRedisRoleOnline(&cfg, cfg.Address())
	require.Error(t, err)
}

func TestSentinelTopologyRebuildKeepsDiscoveryAddress(t *testing.T) {
	sentinel, old, next := miniredis.RunT(t), miniredis.RunT(t), miniredis.RunT(t)
	var promoted atomic.Bool
	for _, node := range []*miniredis.Miniredis{old, next} {
		original := node == old
		node.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
			if !strings.EqualFold(cmd, "info") || len(args) != 1 || args[0] != "replication" {
				return false
			}
			role := "slave"
			if original != promoted.Load() {
				role = "master"
			}
			p.WriteBulk("role:" + role + "\r\n")
			return true
		})
	}
	sentinel.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
		if !strings.EqualFold(cmd, "sentinel") || len(args) != 2 || args[1] != "primary" {
			return false
		}
		a, b := old, next
		if promoted.Load() {
			a, b = next, old
		}
		switch args[0] {
		case "get-master-addr-by-name":
			p.WriteLen(2)
			p.WriteBulk(a.Host())
			p.WriteBulk(a.Port())
		case "replicas":
			p.WriteLen(1)
			p.WriteLen(6)
			for _, v := range []string{"ip", b.Host(), "port", b.Port(), "flags", "slave"} {
				p.WriteBulk(v)
			}
		default:
			return false
		}
		return true
	})
	cfg := config.RedisConfig{Type: config.RedisTypeSentinel, Addresses: []string{sentinel.Addr()}, SentinelOptions: &config.RedisSentinelOptions{MasterName: "primary"}}
	require.NoError(t, FixTopology(&cfg))
	initial := cfg.SelNodes(false, config.SelNodeStrategyMaster)
	require.Len(t, initial, 1)
	require.Equal(t, old.Addr(), initial[0].Address())
	promoted.Store(true)
	require.NoError(t, FixTopology(&cfg))
	master := cfg.SelNodes(false, config.SelNodeStrategyMaster)[0]
	replica := cfg.SelNodes(false, config.SelNodeStrategySlave)[0]
	require.Equal(t, next.Addr(), master.Address())
	require.Equal(t, old.Addr(), replica.Address())
	require.Equal(t, []string{sentinel.Addr()}, master.SentinelDiscoveryAddresses())
	role, err := GetRedisRoleOnline(&initial[0], old.Addr())
	require.NoError(t, err)
	require.Equal(t, config.RedisRoleSlave, role)
	role, err = GetRedisRoleOnline(&cfg, next.Addr())
	require.NoError(t, err)
	require.Equal(t, config.RedisRoleMaster, role)
}
