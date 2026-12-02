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
