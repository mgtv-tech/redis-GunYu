package cmd

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/cluster"
	usync "github.com/mgtv-tech/redis-GunYu/pkg/sync"
	"github.com/mgtv-tech/redis-GunYu/syncer"
	"github.com/stretchr/testify/require"
)

type failedLeaderLookup struct {
	cluster.Election
	campaignErr, leaderErr error
}

func (e failedLeaderLookup) Campaign(context.Context) (cluster.ClusterRole, error) {
	return cluster.RoleFollower, e.campaignErr
}
func (e failedLeaderLookup) Leader(context.Context) (*cluster.RoleInfo, error) {
	return nil, e.leaderErr
}

type electionFixture struct {
	controlPeers
	elect cluster.Election
}

func (e electionFixture) NewElection(context.Context, string, string) cluster.Election {
	return e.elect
}
func TestElectionFailureStopsOnlyConfiguredInput(t *testing.T) {
	sc := controlCommand(t)
	cfg := config.GetSyncerConfig()
	cfg.Cluster = &config.ClusterConfig{GroupName: "retry", LeaseRenewInterval: time.Second}
	db := miniredis.RunT(t)
	db.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
		if strings.EqualFold(cmd, "info") {
			p.WriteBulk("role:master\r\n")
			return true
		}
		return false
	})
	in := standaloneTestRedis(db.Addr())
	for _, tc := range []struct {
		name  string
		elect failedLeaderLookup
		want  error
	}{
		{"campaign", failedLeaderLookup{campaignErr: errors.New("lease unavailable")}, syncer.ErrRestart},
		{"leader_lookup", failedLeaderLookup{leaderErr: errors.New("leader unavailable")}, syncer.ErrBreak},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wait := usync.NewWaitCloser(nil)
			defer wait.Close(nil)
			sc.runCluster(wait, electionFixture{elect: tc.elect}, []syncer.SyncerConfig{{Input: in, Channel: config.ChannelConfig{Type: config.ChannelTypeMemory, Memory: &config.MemoryConfig{MaxSize: 4096, LogSize: 1024}}}})
			select {
			case <-wait.Done():
			case <-time.After(3 * time.Second):
				wait.Close(context.DeadlineExceeded)
			}
			wait.WgWait()
			require.ErrorIs(t, wait.Error(), tc.want)
			require.Nil(t, sc.getSyncer(in.Address()).sync)
		})
	}
}

func TestRDBActionSelectsDecoderAndTarget(t *testing.T) {
	c := NewRdbCmd()
	defer c.Stop()
	require.Equal(t, "redis.rdb", c.Name())
	cfg := config.GetRdbCmdConfig()
	old := *cfg
	defer func() { *cfg = old }()
	oldOut := os.Stdout
	defer func() { os.Stdout = oldOut }()
	cfg.RdbPath = filepath.Join(t.TempDir(), "source.rdb")
	payload := append([]byte("REDIS0009"), 0, 1, 'k', 1, '7', 255)
	payload = append(payload, make([]byte, 8)...)
	require.NoError(t, os.WriteFile(cfg.RdbPath, payload, 0600))
	cfg.Action = "print"
	cfg.Print.Output = filepath.Join(t.TempDir(), "objects")
	cfg.Print.NoLogValue = true
	cfg.Print.ModuleAuxPolicy = config.ModuleAuxPolicyFail
	require.NoError(t, c.Run())
	b, err := os.ReadFile(cfg.Print.Output)
	require.NoError(t, err)
	require.Contains(t, string(b), `"key":"k"`)
	os.Stdout = oldOut
	db := miniredis.RunT(t)
	target := standaloneTestRedis(db.Addr())
	target.Version = "7.4.1"
	enabled := false
	cfg.Action = "load"
	cfg.Load = config.RdbCmdLoad{Redis: &target, Replay: config.ReplayConfig{KeyExists: "replace", TargetDb: -1, ReplayRdbParallel: 1, ReplayRdbEnableRestore: &enabled}}
	require.NoError(t, c.Run())
	v, err := db.Get("k")
	require.NoError(t, err)
	require.Equal(t, "7", v)
	cfg.Action = "other"
	require.Panics(t, func() { c.Run() })
	require.Error(t, c.Print(cfg.RdbPath, &config.RdbCmdPrint{Output: t.TempDir()}))
}

func TestDiffCommandDispatchAndStop(t *testing.T) {
	c := NewDiffCmd()
	require.Equal(t, "redis.diff", c.Name())
	flags := config.GetFlag()
	old := flags.DiffCmd.DiffMode
	defer func() { flags.DiffCmd.DiffMode = old }()
	flags.DiffCmd.DiffMode = "scan"
	require.NoError(t, c.Run())
	flags.DiffCmd.DiffMode = "other"
	require.Panics(t, func() { c.Run() })
	require.NoError(t, c.Stop())
	require.ErrorIs(t, c.ctx.Err(), context.Canceled)
}

type expiringLeader struct {
	cluster.Election
	renewErr, resignErr error
	renews, resigns     int
}

func (e *expiringLeader) Campaign(context.Context) (cluster.ClusterRole, error) {
	return cluster.RoleLeader, nil
}
func (e *expiringLeader) Renew(context.Context) error  { e.renews++; return e.renewErr }
func (e *expiringLeader) Resign(context.Context) error { e.resigns++; return e.resignErr }
func TestPausedLeaderReleasesElectionAfterLeaseLoss(t *testing.T) {
	for _, resign := range []error{nil, errors.New("resign unavailable")} {
		sc := controlCommand(t)
		cfg := config.GetSyncerConfig()
		cfg.Cluster = &config.ClusterConfig{GroupName: "orders", LeaseRenewInterval: 10 * time.Millisecond}
		cfg.Server.InitialPaused = true
		cfg.Server.GracefullStopTimeout = time.Second
		s := miniredis.RunT(t)
		s.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
			if strings.EqualFold(cmd, "info") {
				p.WriteBulk("role:master\r\n")
				return true
			}
			return false
		})
		in := standaloneTestRedis(s.Addr())
		elect := &expiringLeader{renewErr: errors.New("lease lost"), resignErr: resign}
		wait := usync.NewWaitCloser(nil)
		sc.runCluster(wait, electionFixture{elect: elect}, []syncer.SyncerConfig{{Input: in, Channel: config.ChannelConfig{Type: config.ChannelTypeMemory, Memory: &config.MemoryConfig{MaxSize: 4096, LogSize: 1024}}}})
		select {
		case <-wait.Done():
		case <-time.After(4 * time.Second):
			wait.Close(context.DeadlineExceeded)
		}
		wait.WgWait()
		require.ErrorIs(t, wait.Error(), elect.renewErr)
		if resign != nil {
			require.ErrorIs(t, wait.Error(), resign)
		}
		require.GreaterOrEqual(t, elect.renews, 1)
		require.Equal(t, 1, elect.resigns)
		require.Nil(t, sc.getSyncer(in.Address()).sync)
		require.Empty(t, s.Keys())
	}
}
func TestClusterConfigurationPairsWholeShards(t *testing.T) {
	sc := controlCommand(t)
	cfg := config.GetSyncerConfig()
	shards := func(prefix string, swapped bool) config.RedisConfig {
		c := clusterTestRedis(prefix + "1")
		c.Addresses = append(c.Addresses, prefix+"2")
		a, b := c.Addresses[0], c.Addresses[1]
		left := []config.RedisSlotRange{{Left: 0, Right: 3}, {Left: 8, Right: 11}}
		right := []config.RedisSlotRange{{Left: 4, Right: 7}, {Left: 12, Right: 15}}
		if swapped {
			left[1], right[1] = right[1], left[1]
		}
		c.SetClusterShards([]*config.RedisClusterShard{{Master: config.RedisNode{Address: a, Role: config.RedisRoleMaster, Health: "online"}, Slots: config.RedisSlots{Ranges: left}}, {Master: config.RedisNode{Address: b, Role: config.RedisRoleMaster, Health: "online"}, Slots: config.RedisSlots{Ranges: right}}})
		return c
	}
	in := shards("source", false)
	off := false
	cfg.Input = &config.InputConfig{Redis: &in, Mode: config.InputModeStatic, SyncFrom: config.SelNodeStrategyMaster}
	cfg.Channel = &config.ChannelConfig{Type: config.ChannelTypeMemory, Memory: &config.MemoryConfig{MaxSize: 8192, LogSize: 1024}}
	for _, swapped := range []bool{false, true} {
		out := shards("dest", swapped)
		cfg.Output = &config.OutputConfig{Redis: &out, Replay: config.ReplayConfig{ReplayTransaction: &off}}
		configs, wi, wo, txn, err := sc.syncerConfigs()
		require.NoError(t, err)
		require.True(t, wi && wo)
		require.False(t, txn)
		require.Len(t, configs, 2)
		for i, cc := range configs {
			require.False(t, cc.CanTransaction)
			require.EqualValues(t, 4096, cc.Channel.BackendMaxSize())
			if swapped {
				require.Equal(t, out.Addresses, cc.Output.Addresses)
			} else {
				require.Equal(t, out.Addresses[i], cc.Output.Address())
			}
		}
	}
	out := standaloneTestRedis("target")
	cfg.Output.Redis = &out
	configs, wi, wo, txn, err := sc.syncerConfigs()
	require.NoError(t, err)
	require.Len(t, configs, 2)
	require.True(t, wi)
	require.False(t, wo || txn)
	for _, cc := range configs {
		require.Equal(t, out.Address(), cc.Output.Address())
	}
}

func TestCheckpointCleanupRejectsIncompleteClusterMetadata(t *testing.T) {
	sc := controlCommand(t)
	s := miniredis.RunT(t)
	cfg := config.GetSyncerConfig()
	out := clusterTestRedis(s.Addr())
	cfg.Output = &config.OutputConfig{Redis: &out}
	cfg.Input = &config.InputConfig{Redis: &out}
	cfg.Channel = &config.ChannelConfig{Type: config.ChannelTypeMemory}
	sc.syncers["source"] = syncerInfo{sync: &controlInput{run: "active"}, wait: sc.runWait}
	require.NoError(t, s.Set("orders", "12"))
	s.HSet(config.CheckpointKeyHashKey, "active", "cp")
	for _, stage := range []string{"malformed", "read", "delete", "ok"} {
		stage := stage
		s.HSet("cp", "active_runid", "active", "active_offset", "53")
		s.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
			if strings.EqualFold(cmd, "command") && len(args) >= 3 && strings.EqualFold(args[0], "getkeys") {
				p.WriteLen(1)
				p.WriteBulk(args[2])
				return true
			}
			if strings.EqualFold(cmd, "info") {
				p.WriteBulk("role:master\r\nmaster_replid:active\r\nmaster_replid2:old\r\n")
				return true
			}
			if strings.EqualFold(cmd, "hgetall") && args[0] == config.CheckpointKeyHashKey {
				if stage == "malformed" {
					p.WriteLen(1)
					p.WriteBulk("orphan")
					return true
				}
				if stage == "read" {
					p.WriteError("ERR namespace unavailable")
					return true
				}
			}
			if stage == "delete" && strings.EqualFold(cmd, "hdel") {
				p.Close()
				return true
			}
			return false
		})
		if stage != "ok" {
			sc.gcStaleCheckpoint(context.Background())
		}
		err := sc.delCheckpoints(context.Background(), []string{"missing", "source"})
		if stage == "ok" {
			require.NoError(t, err)
			require.Empty(t, s.HGet("cp", "active_offset"))
		} else {
			require.ErrorContains(t, err, map[string]string{"malformed": "not even", "read": "namespace unavailable", "delete": "DelCheckpoint"}[stage])
			require.Equal(t, "53", s.HGet("cp", "active_offset"))
		}
		v, e := s.Get("orders")
		require.NoError(t, e)
		require.Equal(t, "12", v)
	}
}
