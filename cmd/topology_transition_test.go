package cmd

import (
	"context"
	"strings"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis"
	"github.com/stretchr/testify/require"
)

func TestSlotTransitionRestartDecision(t *testing.T) {
	endpoint := func(slots string) *config.RedisConfig {
		s := miniredis.RunT(t)
		nodes := "id " + s.Addr() + "@18000 myself,master - 0 0 1 connected " + slots + "\n"
		s.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
			if strings.EqualFold(cmd, "cluster") && len(args) == 1 && strings.EqualFold(args[0], "nodes") {
				p.WriteBulk(nodes)
				return true
			}
			return false
		})
		c := clusterTestRedis(s.Addr())
		require.NoError(t, redis.FixTopology(&c))
		return &c
	}
	stable, migrating, importing := endpoint("0-16383"), endpoint("0-16383 [42->-other]"), endpoint("0-16383 [42-<-other]")
	partial := endpoint("0-999")
	command := NewSyncerCmd()
	defer command.Stop()
	for _, tc := range []struct {
		name                 string
		in, out              *config.RedisConfig
		transaction, restart bool
	}{
		{"stable_transaction", stable, stable, true, false},
		{"transaction_after_partial_move", stable, partial, true, true},
		{"different_ranges_stay_nontransactional", stable, partial, false, false},
		{"stable_can_restore_transaction", stable, stable, false, true},
		{"source_migrating", migrating, stable, true, true},
		{"target_importing", stable, importing, true, true},
		{"source_still_migrating", migrating, stable, false, false},
		{"target_still_importing", stable, importing, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.restart, command.diffTypology(context.Background(), true, true, tc.in, tc.out, tc.transaction, true, config.SelNodeStrategyMaster, true))
		})
	}
	for _, onInput := range []bool{true, false} {
		old := stable.Clone()
		shard := old.GetClusterShards()[0].Clone()
		shard.Master.Address = "previous-owner:6379"
		old.SetClusterShards([]*config.RedisClusterShard{shard})
		in, out := stable, old
		if onInput {
			in, out = old, stable
		}
		require.True(t, command.diffTypology(context.Background(), true, true, in, out, true, true, config.SelNodeStrategyMaster, true))
	}
}

func TestShardSlotComparisonIgnoresDiscoveryOrder(t *testing.T) {
	shard := func(left, right int) *config.RedisClusterShard {
		return &config.RedisClusterShard{Slots: config.RedisSlots{Ranges: []config.RedisSlotRange{{Left: left, Right: right}}}}
	}
	before := []*config.RedisClusterShard{shard(0, 8191), shard(8192, 16383)}
	require.True(t, shardsEqual(before, []*config.RedisClusterShard{before[1], before[0]}))
	require.False(t, shardsEqual(before, before[:1]))
	require.False(t, shardsEqual(before, []*config.RedisClusterShard{shard(0, 8192), shard(8193, 16383)}))
}

func TestMigrationProbePropagatesUnavailableSource(t *testing.T) {
	db := miniredis.RunT(t)
	cfg := clusterTestRedis(db.Addr())
	cfg.SetClusterShards([]*config.RedisClusterShard{{Master: config.RedisNode{Address: db.Addr()}}})
	db.SetError("ERR topology unavailable")
	migrating, err := checkMigrating(context.Background(), cfg)
	require.ErrorContains(t, err, "topology unavailable")
	require.False(t, migrating)
	db.Close()
	migrating, err = checkMigrating(context.Background(), cfg)
	require.Error(t, err)
	require.False(t, migrating)
}
