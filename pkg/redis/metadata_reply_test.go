package redis

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/log"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	"github.com/stretchr/testify/require"
)

func TestShardDiscoveryReplyVersions(t *testing.T) {
	const nodes = "rep 127.0.0.1:7301@17301 slave,fail master 0 0 1 connected\nmaster 127.0.0.1:7300@17300 myself,master - 0 0 1 connected 100-199 9 [8->-other]\n"
	ranges := []config.RedisSlotRange{{Left: 9, Right: 9}, {Left: 100, Right: 199}}
	for _, version := range []string{"6.2.0", "7.4.1"} {
		t.Run(version, func(t *testing.T) {
			cli := &fakeRoleRedis{doFn: func(cmd string, args ...interface{}) (interface{}, error) {
				require.Equal(t, "cluster", cmd)
				if args[0] == "nodes" {
					return nodes, nil
				}
				require.Equal(t, []interface{}{"shards"}, args)
				return []interface{}{[]interface{}{[]byte("slots"), []interface{}{int64(100), int64(199), int64(9), int64(9)}, "nodes", []interface{}{
					[]interface{}{"id", "master", "role", "master", "ip", "?", "endpoint", "127.0.0.1", "port", int64(7300), "tls-port", int64(17300), "health", "online", "replication-offset", int64(128)},
					[]interface{}{"id", "rep", "role", "replica", "hostname", "127.0.0.1", "port", int64(7301), "health", "fail", "replication-offset", int64(120)},
				}}}, nil
			}}
			shards, err := GetAllClusterShard(cli, version)
			require.NoError(t, err)
			require.Len(t, shards, 1)
			shard := shards[0]
			require.Equal(t, ranges, shard.Slots.Ranges)
			require.Equal(t, "master", shard.Master.Id)
			require.Equal(t, "127.0.0.1:7300", shard.Master.Address)
			require.Equal(t, config.RedisRoleMaster, shard.Master.Role)
			require.Equal(t, "online", shard.Master.Health)
			require.Len(t, shard.Slaves, 1)
			rep := shard.Slaves[0]
			require.Equal(t, "rep", rep.Id)
			require.Equal(t, "127.0.0.1:7301", rep.Address)
			require.Equal(t, config.RedisRoleSlave, rep.Role)
			require.Equal(t, "fail", rep.Health)
			if version == "7.4.1" {
				require.EqualValues(t, 128, shard.Master.ReplOffset)
				require.EqualValues(t, 17300, shard.Master.TlsPort)
				require.EqualValues(t, 120, rep.ReplOffset)
			}
			migrating, err := GetClusterIsMigrating(cli)
			require.NoError(t, err)
			require.True(t, migrating)
		})
	}
	for _, tc := range []struct {
		version string
		reply   interface{}
	}{
		{"6", "m 127.0.0.1:bad@100 master - 0 0 1 connected 1-2"},
		{"6", "m 127.0.0.1:7300@17300 master - 0 0 1 connected x-2"},
		{"6", "m 127.0.0.1:7300@17300 master - 0 0 1 connected 1-x"},
		{"7", nil}, {"7", []interface{}{int64(7)}}, {"7", []interface{}{[]interface{}{"slots", []interface{}{nil, int64(1)}}}},
		{"7", []interface{}{[]interface{}{"nodes", []interface{}{"bad"}}}},
		{"7", []interface{}{[]interface{}{"nodes", []interface{}{[]interface{}{"role", int64(7)}}}}},
		{"7", []interface{}{[]interface{}{"nodes", []interface{}{[]interface{}{"id", "rep", "role"}}}}},
		{"7", []interface{}{[]interface{}{"nodes", []interface{}{[]interface{}{"id", "rep"}}}}},
		{"7", []interface{}{[]interface{}{"nodes", []interface{}{[]interface{}{"role", "all", "id", "rep"}}}}},
		{"7", []interface{}{[]interface{}{"nodes", []interface{}{[]interface{}{"port", "bad"}}}}},
	} {
		shards, err := GetAllClusterShard(&fakeRoleRedis{doFn: func(string, ...interface{}) (interface{}, error) { return tc.reply, nil }}, tc.version)
		require.Error(t, err)
		require.Nil(t, shards)
	}
}

func TestMetadataQueriesOnOneConnection(t *testing.T) {
	s := miniredis.RunT(t)
	const ids = "master_replid:r1\r\nmaster_replid2:r0\r\n"
	s.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
		if strings.EqualFold(cmd, "info") && len(args) == 1 {
			switch strings.ToLower(args[0]) {
			case "replication":
				p.WriteBulk(ids)
				return true
			case "server":
				p.WriteBulk("# Server\r\nredis_version:7.4.1\r\n")
				return true
			}
		}
		return false
	})
	cfg := config.RedisConfig{Type: config.RedisTypeStandalone, Addresses: []string{s.Addr()}}
	require.NoError(t, FixVersion(&cfg))
	require.Equal(t, "7.4.1", cfg.Version)
	require.NoError(t, FixTopology(&cfg))
	require.Equal(t, s.Addr(), cfg.GetClusterShards()[0].Master.Address)
	conn, err := NewStandaloneRedis(cfg)
	require.NoError(t, err)
	defer conn.Close()
	a, b, err := conn.GetInfoReplication()
	require.NoError(t, err)
	require.Equal(t, []string{"r1", "r0"}, []string{a, b})
	cli := conn.Client()
	a, b, err = GetRunIds(cli)
	require.NoError(t, err)
	require.Equal(t, []string{"r1", "r0"}, []string{a, b})
	require.NoError(t, conn.SelectDB(2))
	require.NoError(t, HSet(cli, "cp", "run", "r1", "offset", "123", "old", "1"))
	all, err := HGetAll(cli, "cp")
	require.NoError(t, err)
	require.Len(t, all, 6)
	value, err := HGet(cli, "cp", "offset")
	require.NoError(t, err)
	require.Equal(t, "123", value)
	require.NoError(t, HDel(cli, "cp", "old", "run"))
	require.NoError(t, HDel(cli, "cp", "offset"))
	_, err = HGet(cli, "cp", "offset")
	require.ErrorIs(t, err, common.ErrNil)
	require.False(t, s.DB(2).Exists("cp"))
	raw, err := ParseKeyspace([]byte("# Keyspace\r\ndb0:keys=2,expires=1\r\ndb12:keys=3,expires=0\r\n"))
	require.NoError(t, err)
	require.Equal(t, map[int32]int64{0: 2, 12: 3}, raw)
	for _, bad := range []string{"# Server", "# Keyspace\ndbX:keys=1", "# Keyspace\ndb0:expires=2", "# Keyspace\ndb0:keys=NaN"} {
		_, err := ParseKeyspace([]byte(bad))
		require.Error(t, err)
	}
}

func TestReplicationHandshakeRefusals(t *testing.T) {
	for _, tc := range []struct {
		name       string
		send       func(*StandaloneRedis) error
		ok, failed string
	}{
		{"port", func(s *StandaloneRedis) error { return s.SendPSyncListeningPort(8123) }, "ok", "ERR port"},
		{"capability", (*StandaloneRedis).SendPSyncCapabilities, "OK", "ERR capa"},
		{"select", func(s *StandaloneRedis) error { return s.SelectDB(2) }, "OK", "ERR select"},
		{"auth", func(s *StandaloneRedis) error { return s.AuthPassword("auth", "test-token") }, "OK", "ERR auth"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cli := &stubPSyncClient{results: []psyncReceiveResult{{reply: tc.ok}, {reply: tc.failed}, {err: io.ErrUnexpectedEOF}}, writer: bufio.NewWriter(io.Discard)}
			c := &StandaloneRedis{cli: cli, logger: log.WithLogger("[test]")}
			require.NoError(t, tc.send(c))
			require.ErrorContains(t, tc.send(c), tc.failed)
			require.ErrorIs(t, tc.send(c), io.ErrUnexpectedEOF)
		})
	}
	for _, header := range []string{"", "!bad", "$7", "$bad\r\n", "\n$5\r\nhello"} {
		source := &StandaloneRedis{cli: &stubPSyncClient{results: []psyncReceiveResult{{reply: "FULLRESYNC id 321"}}, reader: bufio.NewReader(strings.NewReader(header))}, logger: log.WithLogger("[test]")}
		id, offset, wait, err := source.SendPSync("?", -1)
		require.NoError(t, err)
		require.Equal(t, "id", id)
		require.EqualValues(t, 321, offset)
		info := <-wait
		if strings.HasSuffix(header, "hello") {
			require.NoError(t, info.Err)
			require.EqualValues(t, 5, info.Size)
			p := make([]byte, 5)
			_, err := io.ReadFull(source.Client().BufioReader(), p)
			require.NoError(t, err)
			require.Equal(t, "hello", string(p))
		} else {
			require.Error(t, info.Err)
		}
	}
	var wire bytes.Buffer
	c := &StandaloneRedis{cli: &stubPSyncClient{writer: bufio.NewWriter(&wire)}}
	require.NoError(t, c.SendPSyncAck(211))
	require.Equal(t, "*3\r\n$8\r\nreplconf\r\n$3\r\nack\r\n$3\r\n211\r\n", wire.String())
}

func TestSlotOwnerReplyBoundaries(t *testing.T) {
	node := []interface{}{[]byte("127.0.0.1"), int64(7300)}
	rep := []interface{}{[]byte("127.0.0.2"), int64(7301)}
	valid := []interface{}{[]interface{}{int64(7), int64(16383), node, rep}, []interface{}{int64(0), int64(0), node}}
	cli := &fakeRoleRedis{doFn: func(cmd string, args ...interface{}) (interface{}, error) {
		require.Equal(t, "cluster", cmd)
		require.Equal(t, []interface{}{"slots"}, args)
		return valid, nil
	}}
	owners, err := GetSlotDistribution(cli)
	require.NoError(t, err)
	require.Len(t, owners, 2)
	require.Equal(t, "127.0.0.1:7300", owners[0].Master)
	require.Equal(t, 0, owners[0].SlotLeftBoundary)
	require.Equal(t, 16383, owners[1].SlotRightBoundary)
	require.Equal(t, []string{"127.0.0.2:7301"}, owners[1].Slave)
	require.True(t, CheckSlotDistributionEqual(owners, owners))
	require.False(t, CheckSlotDistributionEqual(owners, owners[1:]))
	require.False(t, CheckSlotDistributionEqual(owners[:1], owners[1:]))
	malformed := []interface{}{
		true,
		[]interface{}{"bad range"},
		[]interface{}{[]interface{}{nil, int64(2), node}},
		[]interface{}{[]interface{}{int64(1)}},
		[]interface{}{[]interface{}{int64(1), int64(2)}},
		[]interface{}{[]interface{}{int64(1), int64(2), []interface{}{"a"}}},
		[]interface{}{[]interface{}{int64(-1), int64(2), node}},
		[]interface{}{[]interface{}{int64(2), int64(1), node}},
		[]interface{}{[]interface{}{int64(0), int64(16384), node}},
		[]interface{}{[]interface{}{int64(1), int64(2), "bad node"}},
		[]interface{}{[]interface{}{int64(1), int64(2), []interface{}{nil, int64(1)}}},
		[]interface{}{[]interface{}{int64(1), int64(2), []interface{}{"a", nil}}},
	}
	for _, reply := range malformed {
		cli.doFn = func(string, ...interface{}) (interface{}, error) { return reply, nil }
		owners, err := GetSlotDistribution(cli)
		require.Error(t, err, "reply=%#v", reply)
		require.Nil(t, owners)
		byNode, all, err := GetClusterSlotDistribution(cli)
		require.Error(t, err)
		require.Nil(t, byNode)
		require.Nil(t, all)
	}
	cli.doFn = func(string, ...interface{}) (interface{}, error) {
		return []interface{}{valid[0], []interface{}{int64(1), nil, node}}, nil
	}
	owners, err = GetSlotDistribution(cli)
	require.ErrorIs(t, err, common.ErrNil)
	require.Nil(t, owners)
	byNode, all, err := GetClusterSlotDistribution(cli)
	require.ErrorIs(t, err, common.ErrNil)
	require.Nil(t, byNode)
	require.Nil(t, all)
	fail := errors.New("closed stream")
	cli.doFn = func(string, ...interface{}) (interface{}, error) { return nil, fail }
	_, err = GetSlotDistribution(cli)
	require.ErrorIs(t, err, fail)
	_, _, err = GetClusterSlotDistribution(cli)
	require.ErrorIs(t, err, fail)
}
