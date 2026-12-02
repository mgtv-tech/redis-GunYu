package cmd

import (
	"strings"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/syncer"
	"github.com/stretchr/testify/require"
)

func TestReplayTransactionSelectionAcrossTopologies(t *testing.T) {
	for _, tc := range []struct {
		name                                  string
		sourceCluster, targetCluster, enabled bool
		// Changes the target topology probe after its slots have been read.
		migrating       bool
		wantTransaction bool
	}{
		{"standalone", false, false, true, false, true},
		{"standalone_disabled", false, false, false, false, false},
		{"cluster_source", true, false, true, false, true},
		{"cluster_target", false, true, true, false, false},
		{"same_slots", true, true, true, false, true},
		{"same_slots_disabled", true, true, false, false, false},
		{"target_slot_in_transit", true, true, true, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source, target := miniredis.RunT(t), miniredis.RunT(t)
			newConfig := func(s *miniredis.Miniredis, clustered, migrating bool) config.RedisConfig {
				if !clustered {
					return standaloneTestRedis(s.Addr())
				}
				nodes := "id " + s.Addr() + "@18000 myself,master - 0 0 1 connected 0-16383"
				if migrating {
					nodes += " [42->-other]"
				}
				s.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
					if strings.EqualFold(cmd, "cluster") && len(args) == 1 && strings.EqualFold(args[0], "nodes") {
						p.WriteBulk(nodes + "\n")
						return true
					}
					return false
				})
				return clusterTestRedis(s.Addr())
			}
			in, out := newConfig(source, tc.sourceCluster, false), newConfig(target, tc.targetCluster, tc.migrating)
			cfg := config.GetSyncerConfig()
			prev := *cfg
			defer func() { *cfg = prev }()
			cfg.Input = &config.InputConfig{Redis: &in, Mode: config.InputModeDynamic, SyncFrom: config.SelNodeStrategyMaster}
			cfg.Output = &config.OutputConfig{Redis: &out, Replay: config.ReplayConfig{ReplayTransaction: &tc.enabled}}
			cfg.Channel = &config.ChannelConfig{Type: config.ChannelTypeMemory, Memory: &config.MemoryConfig{MaxSize: 4096}}
			command := NewSyncerCmd()
			defer command.Stop()
			routes, watchIn, watchOut, txn, err := command.syncerConfigs()
			require.NoError(t, err)
			require.Len(t, routes, 1)
			require.Equal(t, source.Addr(), routes[0].Input.Address())
			require.Equal(t, target.Addr(), routes[0].Output.Address())
			require.Equal(t, tc.wantTransaction, routes[0].CanTransaction)
			require.Equal(t, tc.wantTransaction, txn)
			require.Equal(t, tc.sourceCluster, watchIn)
			require.Equal(t, tc.targetCluster, watchOut)
			require.Equal(t, tc.migrating, out.IsMigrating())
			if !tc.sourceCluster && !tc.targetCluster {
				in.Addresses = append(in.Addresses, source.Addr())
				in.SetClusterShards(append(in.GetClusterShards(), in.GetClusterShards()[0].Clone()))
				routes, _, _, _, err = command.syncerConfigs()
				require.ErrorIs(t, err, syncer.ErrQuit)
				require.Empty(t, routes)
			}
		})
	}
}
