package syncer

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/checkpoint"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	usync "github.com/mgtv-tech/redis-GunYu/pkg/sync"
	"github.com/stretchr/testify/require"
)

func TestBisyncModesResumeAfterTransaction(t *testing.T) {
	for _, mode := range []config.ReplayMode{config.ReplayModeSync, config.ReplayModePipeline, config.ReplayModeParallel} {
		t.Run(string(mode), func(t *testing.T) {
			s := miniredis.RunT(t)
			s.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
				if strings.EqualFold(cmd, "info") && len(args) == 1 && args[0] == "keyspace" {
					p.WriteBulk("# Keyspace\r\ndb0:keys=1,expires=0\r\n")
					return true
				}
				return false
			})
			cfg := newReplyTestOutput().cfg
			cfg.Redis.Addresses = []string{s.Addr()}
			cfg.CheckpointName = checkpoint.BisyncCheckpointKeyPrefix + ":resume"
			cfg.BisyncEnabled = true
			cfg.ReplayMode = mode
			cfg.Stats.DisableLog = true
			cfg.CanTransaction = true
			conn, err := client.NewRedis(cfg.Redis)
			require.NoError(t, err)
			defer conn.Close()
			require.NoError(t, checkpoint.SetCheckpoint(conn, &checkpoint.CheckpointInfo{Key: cfg.CheckpointName, RunId: "r1", Offset: 1000, BisyncGeneration: 2, BisyncRootRunID: "r1"}))
			cp, tag := cfg.CheckpointName, checkpoint.BisyncSlotTag(0)
			start := int64(1000)
			for round := 1; round <= 2; round++ {
				out := NewRedisOutput(cfg)
				sp, err := out.StartPoint(context.Background(), []string{"r1"})
				require.NoError(t, err)
				require.Equal(t, StartPoint{RunId: "r1", Offset: start}, sp)
				var wire bytes.Buffer
				writeAofCommand(t, &wire, "MULTI")
				writeAofCommand(t, &wire, "INCRBY", "balance", "3")
				writeAofCommand(t, &wire, "RPUSH", "log", strconv.Itoa(round))
				writeAofCommand(t, &wire, "EXEC")
				end := start + int64(wire.Len())
				func() {
					ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
					defer cancel()
					r, w := io.Pipe()
					defer r.Close()
					defer w.Close()
					done := make(chan error, 1)
					go func() { done <- out.SendAof(ctx, replayStreamReader{stream: bufio.NewReader(r), offset: start}) }()
					_, err := w.Write(wire.Bytes())
					require.NoError(t, err)
					require.Eventually(t, func() bool { return out.bisyncOffset.Load() == end }, 3*time.Second, 5*time.Millisecond)
					require.EqualValues(t, round, out.bisyncSeq.Load())
					if mode == config.ReplayModeSync {
						require.Equal(t, strconv.FormatInt(end, 10), s.HGet(checkpoint.BisyncLatestCheckpointKey(cp, tag), "end_offset"))
						require.False(t, s.Exists(checkpoint.BisyncFrontierKey(cp)))
						require.False(t, s.Exists(checkpoint.BisyncCommitIndexKey(cp, tag)))
					} else {
						// The journal may already have been compacted into a slot GC frontier.
						// Both durable forms must recover the same contiguous boundary.
						require.False(t, s.Exists(checkpoint.BisyncLatestCheckpointKey(cp, tag)))
						require.Eventually(t, func() bool {
							return s.HGet(checkpoint.BisyncFrontierKey(cp), "end_offset") == strconv.FormatInt(end, 10)
						}, 2*time.Second, 5*time.Millisecond)
						// The global frontier is saved before per-slot GC finishes.
						require.Eventually(t, func() bool {
							f, _, err := checkpoint.LoadBisyncGCFrontier(conn, cp, []uint16{0}, []string{"r1"})
							return err == nil && f != nil && f.Offset == end && f.UnitSeq == int64(round)
						}, 2*time.Second, 5*time.Millisecond)
					}
					cancel()
					select {
					case err := <-done:
						if err != nil {
							require.ErrorIs(t, err, context.Canceled)
						}
					case <-time.After(3 * time.Second):
						t.Fatal("replay did not stop")
					}
				}()
				value, err := s.Get("balance")
				require.NoError(t, err)
				require.Equal(t, strconv.Itoa(3*round), value)
				list, err := s.List("log")
				require.NoError(t, err)
				require.Equal(t, []string{"1", "2"}[:round], list)
				start = end
			}
			sp, err := NewRedisOutput(cfg).StartPoint(context.Background(), []string{"r1"})
			require.NoError(t, err)
			require.Equal(t, start, sp.Offset)
		})
	}
}

func TestRecoveredNamespaceAcrossModeSwitch(t *testing.T) {
	cfg := streamTestConfig(t)
	source, target := miniredis.RunT(t), miniredis.RunT(t)
	source.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
		if strings.EqualFold(cmd, "info") && len(args) == 1 && args[0] == "replication" {
			p.WriteBulk("master_replid:current\r\nmaster_replid2:old\r\n")
			return true
		}
		return false
	})
	target.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
		if strings.EqualFold(cmd, "info") && len(args) == 1 && args[0] == "keyspace" {
			p.WriteBulk("# Keyspace\r\ndb0:keys=3,expires=0\r\n")
			return true
		}
		return false
	})
	s := newTestSyncerForCheckpointMigration()
	s.cfg.Input = config.RedisConfig{Type: config.RedisTypeStandalone, Addresses: []string{source.Addr()}}
	s.cfg.Output = config.RedisConfig{Type: config.RedisTypeStandalone, Addresses: []string{target.Addr()}}
	s.cfg.CanTransaction = true
	cli, err := client.NewRedis(s.cfg.Output)
	require.NoError(t, err)
	defer cli.Close()
	wait := usync.NewWaitCloser(nil)
	defer wait.Close(nil)
	// Start with a pre-bisync root. Switching recovery families must carry
	// its accepted position forward without replaying the business write.
	require.NoError(t, checkpoint.SetCheckpointHash(cli, "old", "ordinary-root"))
	require.NoError(t, checkpoint.SetCheckpoint(cli, &checkpoint.CheckpointInfo{Key: "ordinary-root", Version: config.Version, RunId: "old", Offset: 1000}))
	require.NoError(t, target.Set("account", "7"))
	*cfg.Output.Replay.BisyncEnabled = true
	names := make([]string, 0, 4)
	for _, mode := range []config.ReplayMode{config.ReplayModeSync, config.ReplayModePipeline, config.ReplayModeParallel, config.ReplayModeSync} {
		cfg.Output.Replay.Mode = mode
		out, err := s.newOutput(wait)
		require.NoError(t, err)
		name := out.cfg.CheckpointName
		require.Contains(t, name, checkpoint.BisyncCheckpointKeyPrefix+":")
		require.Equal(t, name, target.HGet(config.CheckpointKeyHashKey, "current"))
		// Each mode opens the normal RedisOutput recovery path.
		sp, err := out.StartPoint(wait.Context(), []string{"current", "old"})
		require.NoError(t, err)
		require.EqualValues(t, 1000, sp.Offset)
		require.Equal(t, "old", sp.RunId)
		v, err := target.Get("account")
		require.NoError(t, err)
		require.Equal(t, "7", v)
		names = append(names, name)
	}
	require.NotEqual(t, names[0], names[1])
	require.Equal(t, names[1], names[2])
	require.NotEqual(t, names[2], names[3])
}

func TestCheckpointKeyFollowsShardSlotRange(t *testing.T) {
	for _, r := range []config.RedisSlotRange{{Left: 7, Right: 7}, {Left: 5300, Right: 5330}} {
		k := choseKeyInSlots(config.CheckpointKey, &config.RedisSlots{Ranges: []config.RedisSlotRange{r}})
		require.NotEmpty(t, k)
		slot := int(redis.KeyToSlot(k))
		require.GreaterOrEqual(t, slot, r.Left)
		require.LessOrEqual(t, slot, r.Right)
	}
	require.Empty(t, choseKeyInSlots(config.CheckpointKey, &config.RedisSlots{}))
}

type rdbDiscoveryNode struct {
	client.Redis
	addresses []string
}

func (nodes rdbDiscoveryNode) IterateNodes(visit func(string, interface{}, error), cmd string, args ...interface{}) {
	for _, addr := range nodes.addresses {
		visit(addr, "PONG", nil)
	}
}

func TestBisyncRDBTargetsAfterSlotReassignment(t *testing.T) {
	cfg := newReplyTestOutput().cfg
	cfg.Redis.Type = config.RedisTypeCluster
	cfg.BisyncEnabled = true
	cfg.Redis.ClusterOptions = &config.RedisClusterOptions{}
	ranges := map[string]*config.RedisSlots{"new-primary": {Ranges: []config.RedisSlotRange{{Left: 7000, Right: 16383}}}, "other": {Ranges: []config.RedisSlotRange{{Left: 0, Right: 6999}}}}
	cfg.Redis.SetSlots(ranges, &config.RedisSlots{Ranges: []config.RedisSlotRange{{Left: 0, Right: 16383}}})
	out := NewRedisOutput(cfg)
	_, err := out.bisyncRdbGlobalTargets(nil)
	require.ErrorContains(t, err, "no cluster shard metadata")
	targets, err := out.bisyncRdbGlobalTargets(rdbDiscoveryNode{addresses: []string{"other", "new-primary", "new-primary"}})
	require.NoError(t, err)
	require.Len(t, targets, 2)
	for i, addr := range []string{"new-primary", "other"} {
		require.Equal(t, addr, targets[i].Address)
		slot := uint16(ranges[addr].Ranges[0].Left)
		require.Equal(t, slot, targets[i].Slot)
		require.Equal(t, slot, redis.KeyToSlot(checkpoint.BisyncMarkerKey("cp", targets[i].SlotTag)))
	}
	targets, err = out.bisyncRdbGlobalTargets(rdbDiscoveryNode{addresses: []string{"other", "retired"}})
	require.ErrorContains(t, err, "retired")
	require.Empty(t, targets)
}
