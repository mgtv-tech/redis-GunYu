//go:build integration

package syncer

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/checkpoint"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	"github.com/stretchr/testify/require"
)

// Commit sequence 2 on a different primary before sequence 1 is rejected.
// Open fresh output connections for both restarts and inspect the actual keys.
func TestBisyncClusterReplayClosesGapWithoutRepeatingIncrement(t *testing.T) {
	addr := os.Getenv("TEST_REDIS_CLUSTER_ADDR")
	if addr == "" && os.Getenv("REQUIRE_REDIS_INTEGRATION") != "1" {
		t.Skip("requires the integration runner cluster")
	}
	require.NotEmpty(t, addr)
	for _, mode := range []config.ReplayMode{config.ReplayModeParallel, config.ReplayModePipeline} {
		t.Run(string(mode), func(t *testing.T) {
			ctx := context.Background()
			cfg := newReplyTestOutput().cfg
			name, err := checkpoint.NewBisyncCheckpointName()
			require.NoError(t, err)
			cfg.CheckpointName = name
			cfg.BisyncEnabled = true
			cfg.ReplayMode = mode
			cfg.Redis = config.RedisConfig{Type: config.RedisTypeCluster, Addresses: []string{addr}, ClusterOptions: &config.RedisClusterOptions{HandleMoveErr: true, HandleAskErr: true}}
			out := NewRedisOutput(cfg)
			c, err := out.NewRedisConn(ctx)
			require.NoError(t, err)
			t.Cleanup(func() { c.Close() })
			root := checkpoint.CheckpointInfo{Key: cfg.CheckpointName, RunId: "r", Offset: 1000, Version: config.Version}
			require.NoError(t, checkpoint.SetCheckpoint(c, &root))
			cleanup := []string{root.Key, checkpoint.BisyncFrontierKey(root.Key)}
			t.Cleanup(func() {
				for _, k := range cleanup {
					_, e := common.Int(c.Do("DEL", k))
					require.NoError(t, e)
				}
			})
			makeUnit := func(seq int64, slot uint16) (string, *bisyncReplayUnit) {
				tag := checkpoint.BisyncSlotTag(slot)
				key := "balance:" + cfg.CheckpointName + ":{" + tag + "}"
				unit, e := buildBisyncReplayUnit(seq, 1000+(seq-1)*50, 1000+seq*50, false, []bisyncAofCommand{{Cmd: "incrby", Args: [][]byte{[]byte(key), []byte("7")}}})
				require.NoError(t, e)
				cleanup = append(cleanup, key, checkpoint.BisyncMarkerKey(root.Key, tag), checkpoint.BisyncCommitRecordKey(root.Key, tag, seq), checkpoint.BisyncGCFrontierKey(root.Key, tag), checkpoint.BisyncCommitIndexKey(root.Key, tag))
				return key, unit
			}
			a, first := makeUnit(1, 0)
			b, second := makeUnit(2, 9000)
			_, err = c.Do("SET", a, "text")
			require.NoError(t, err)
			rec, err := out.execBisyncUnit(c, root.RunId, second, false)
			require.NoError(t, err)
			coord := newBisyncFrontierCoordinator(c, checkpoint.BisyncFrontierKey(root.Key), root.Key, cfg.InputName, 0, 1000, root.RunId)
			require.NoError(t, coord.onCommitted(rec))
			require.NoError(t, coord.flush())
			_, err = out.execBisyncUnit(c, root.RunId, first, false)
			require.ErrorContains(t, err, "integer")
			fresh := NewRedisOutput(cfg)
			sp, err := fresh.StartPoint(ctx, []string{root.RunId})
			require.NoError(t, err)
			require.EqualValues(t, 1000, sp.Offset)
			require.Len(t, fresh.bisyncLater, 1)
			coord = newBisyncFrontierCoordinator(c, checkpoint.BisyncFrontierKey(root.Key), root.Key, cfg.InputName, fresh.bisyncSeq.Load(), sp.Offset, root.RunId)
			for _, k := range []string{checkpoint.BisyncFrontierKey(root.Key), checkpoint.BisyncGCFrontierKey(root.Key, second.SlotTag)} {
				n, e := common.Int(c.Do("EXISTS", k))
				require.NoError(t, e)
				require.Zero(t, n)
			}
			_, err = c.Do("SET", a, "10")
			require.NoError(t, err)
			for _, u := range []*bisyncReplayUnit{first, second} {
				r, e := fresh.execBisyncUnit(c, root.RunId, u, false)
				require.NoError(t, e)
				require.NoError(t, coord.onCommitted(r))
			}
			require.NoError(t, coord.flush())
			sp, err = NewRedisOutput(cfg).StartPoint(ctx, []string{root.RunId})
			require.NoError(t, err)
			require.EqualValues(t, 1100, sp.Offset)
			for key, want := range map[string]int{a: 17, b: 7} {
				got, e := common.Int(c.Do("GET", key))
				require.NoError(t, e)
				require.Equal(t, want, got)
			}
		})
	}
}

type refuseRootUpdate struct {
	client.Redis
	root string
}

func (c refuseRootUpdate) Do(cmd string, args ...interface{}) (interface{}, error) {
	if strings.EqualFold(cmd, "hset") && args[0] == c.root {
		return nil, errors.New("injected root acknowledgement failure")
	}
	return c.Redis.Do(cmd, args...)
}

func TestOrdinaryClusterRecoversSlotAcknowledgementAndBlocksPartialTransaction(t *testing.T) {
	addr := os.Getenv("TEST_REDIS_CLUSTER_ADDR")
	if addr == "" && os.Getenv("REQUIRE_REDIS_INTEGRATION") != "1" {
		t.Skip("requires the integration runner cluster")
	}
	require.NotEmpty(t, addr)
	cfg := newReplyTestOutput().cfg
	cfg.CheckpointName = checkRepliesKeys(t, "ordinary-slot", 1)[0]
	cfg.CanTransaction = true
	cfg.EnableResumeFromBreakPoint = true
	cfg.Redis = config.RedisConfig{Type: config.RedisTypeCluster, Addresses: []string{addr}, ClusterOptions: &config.RedisClusterOptions{}}
	ctx := context.Background()
	out := NewRedisOutput(cfg)
	c, e := out.NewRedisConn(ctx)
	require.NoError(t, e)
	t.Cleanup(func() { c.Close() })
	const slot = 9000
	tag := checkpoint.BisyncSlotTag(slot)
	counter := "{" + tag + "}:" + cfg.CheckpointName + ":count"
	bad := "{" + tag + "}:" + cfg.CheckpointName + ":bad"
	local := checkpoint.OrdinarySlotCheckpoint(cfg.CheckpointName, slot)
	t.Cleanup(func() {
		for _, k := range []string{cfg.CheckpointName, local, counter, bad} {
			_, e := common.Int(c.Do("DEL", k))
			require.NoError(t, e)
		}
	})
	cp := checkpoint.CheckpointInfo{Key: cfg.CheckpointName, RunId: "r", Offset: 1000, Version: config.Version}
	require.NoError(t, checkpoint.SetCheckpoint(c, &cp))
	cmd := func(key string) cmdExecution {
		return cmdExecution{Cmd: "incrby", Args: []interface{}{[]byte(key), []byte("1")}}
	}
	_, e = confirmedOrdinaryBatch(refuseRootUpdate{c, cp.Key}, cp, []cmdExecution{cmd(counter)}, 0, 1000, 1100)
	require.ErrorContains(t, e, "injected root")
	sp, e := NewRedisOutput(cfg).StartPoint(ctx, []string{cp.RunId})
	require.NoError(t, e)
	require.EqualValues(t, 1100, sp.Offset)
	_, e = c.Do("SET", bad, "bad")
	require.NoError(t, e)
	_, e = confirmedOrdinaryBatch(c, cp, []cmdExecution{cmd(counter), cmd(bad)}, 0, 1100, 1200)
	require.ErrorContains(t, e, "integer")
	_, e = NewRedisOutput(cfg).StartPoint(ctx, []string{cp.RunId})
	require.ErrorContains(t, e, "replies=ok,error")
	got, e := common.Int(c.Do("GET", counter))
	require.NoError(t, e)
	require.Equal(t, 2, got)
	for key, want := range map[string]int{local: 1100, cp.Key: 1000} {
		v, e := common.Int(c.Do("HGET", key, cp.OffsetKey()))
		require.NoError(t, e)
		require.Equal(t, want, v)
	}
}
