package redis

import (
	"strings"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/stretchr/testify/require"
)

func TestIncompleteMetadataLeavesLastKnownVersion(t *testing.T) {
	db := miniredis.RunT(t)
	for _, reply := range []string{"error", "no_version", "valid"} {
		reply := reply
		db.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
			if !strings.EqualFold(cmd, "info") {
				return false
			}
			switch reply {
			case "error":
				p.WriteError("ERR unavailable")
			case "no_version":
				p.WriteBulk("unrelated:value\r\n")
			default:
				p.WriteBulk("redis_version:7.4.1\r\n")
			}
			return true
		})
		cfg := config.RedisConfig{Type: config.RedisTypeStandalone, Addresses: []string{db.Addr()}}
		err := FixVersion(&cfg)
		if reply == "valid" {
			require.NoError(t, err)
			require.Equal(t, "7.4.1", cfg.Version)
		} else {
			require.Error(t, err)
			require.Empty(t, cfg.Version)
		}
		cfg.Version = "6.2.0"
		require.NoError(t, FixVersion(&cfg))
		require.Equal(t, "6.2.0", cfg.Version)
	}
	require.Error(t, FixTopology(&config.RedisConfig{Type: config.RedisTypeSentinel, Addresses: []string{db.Addr()}}))
}
func TestTopologyProbeRejectsIncompleteNodeAndSlotData(t *testing.T) {
	db := miniredis.RunT(t)
	cfg := config.RedisConfig{Type: config.RedisTypeStandalone, Addresses: []string{db.Addr()}}
	c, err := client.NewRedis(cfg)
	require.NoError(t, err)
	defer c.Close()
	for _, cmd := range []string{"cluster", "select", "info", "set"} {
		cmd := cmd
		db.Server().SetPreHook(func(p *server.Peer, actual string, args ...string) bool {
			if strings.EqualFold(actual, cmd) {
				p.WriteError("ERR not available")
				return true
			}
			return false
		})
		switch cmd {
		case "cluster":
			_, err = GetClusterIsMigrating(c)
			require.Error(t, err)
			_, err = GetAllClusterShard4(c)
			require.Error(t, err)
			_, err = GetAllClusterShard7(c)
			require.Error(t, err)
		case "select":
			require.Error(t, SelectDB(c, 4))
		case "info":
			_, _, err = GetRunIds(c)
			require.Error(t, err)
		case "set":
			require.Error(t, set(c, []byte("k"), []byte("v")))
			require.False(t, db.Exists("k"))
		}
	}
}

func TestClusterDiscoveryUsesReachableAdvertisedAddress(t *testing.T) {
	for _, tc := range []struct{ ip, endpoint, want string }{{"127.0.0.7", "service", "127.0.0.7:7070"}, {"?", "service", "service:7070"}, {"?", "?", "replica:7070"}} {
		node := []interface{}{"role", "master", "port", int64(7070), "ip", tc.ip, "endpoint", tc.endpoint, "hostname", "replica"}
		wrap := func(n []interface{}) []interface{} {
			return []interface{}{[]interface{}{"slots", []interface{}{int64(0), int64(10)}, "nodes", []interface{}{n}}}
		}
		shards, err := parseClusterShards(wrap(node))
		require.NoError(t, err)
		require.Len(t, shards, 1)
		require.Equal(t, tc.want, shards[0].Master.Address)
		_, err = parseClusterShards(wrap([]interface{}{[]interface{}{}, int64(1)}))
		require.Error(t, err)
	}
	_, err := clusterNodesToShards("id 127.0.0.1:7000@17000 master - 0 0 1 connected bad")
	require.Error(t, err)
}
