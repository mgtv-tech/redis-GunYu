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
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/checkpoint"
	"github.com/stretchr/testify/require"
)

func TestColdReplayAfterRejectedFullsyncCleanupAppliesOnlyNewIncrement(t *testing.T) {
	s := miniredis.RunT(t)
	cfg := newReplyTestOutput().cfg
	cfg.Redis = config.RedisConfig{Type: config.RedisTypeCluster, Otype: config.RedisTypeCluster, Addresses: []string{s.Addr()}, ClusterOptions: &config.RedisClusterOptions{}}
	cfg.Redis.SetClusterShards([]*config.RedisClusterShard{{
		Slots:  config.RedisSlots{Ranges: []config.RedisSlotRange{{Left: 0, Right: 16383}}},
		Master: config.RedisNode{Address: s.Addr(), Role: config.RedisRoleMaster, Health: "online"},
	}})
	cfg.CanTransaction, cfg.EnableResumeFromBreakPoint, cfg.Stats.DisableLog = true, true, true
	const run, root = "r1", "order-history"
	cfg.CheckpointName = root
	tag := checkpoint.BisyncSlotTag(42)
	counter := "{" + tag + "}:orders"
	local := checkpoint.OrdinarySlotCheckpoint(root, 42)
	for key, offset := range map[string]int64{root: 1000, local: 1100} {
		cp := checkpoint.CheckpointInfo{Key: key, RunId: run, Version: "v1", Offset: offset, Mtime: 1}
		s.HSet(key, cp.KeyValus()...)
	}
	require.NoError(t, s.Set(counter, "12"))
	s.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
		// miniredis has no COMMAND GETKEYS implementation for these read commands.
		if strings.EqualFold(cmd, "command") && len(args) == 3 && strings.EqualFold(args[0], "getkeys") && (strings.EqualFold(args[1], "hgetall") || strings.EqualFold(args[1], "exists") || strings.EqualFold(args[1], "hkeys")) {
			p.WriteLen(1)
			p.WriteBulk(args[2])
			return true
		}
		if strings.EqualFold(cmd, "hdel") && args[0] == root {
			p.WriteError("NOPERM keep this root")
			return true
		}
		return false
	})
	ctx := context.Background()
	retiring := NewRedisOutput(cfg)
	c, err := retiring.NewRedisConn(ctx)
	require.NoError(t, err)
	_, err = checkpoint.DelCheckpointHistory(c, root, []string{run})
	require.ErrorContains(t, err, "NOPERM")
	require.NoError(t, c.Close())
	cold := NewRedisOutput(cfg)
	sp, err := cold.StartPoint(ctx, []string{run})
	require.NoError(t, err)
	require.Equal(t, StartPoint{RunId: run, DbId: 0, Offset: 1100}, sp)

	// The retained source suffix contains the increment that took the target
	// from 5 to 12 and a later increment of 4 written while the input was paused.
	var history bytes.Buffer
	writeAofCommand(t, &history, "INCRBY", counter, "7")
	left := int64(1100 - history.Len())
	writeAofCommand(t, &history, "INCRBY", counter, "4")
	end := left + int64(history.Len())
	r, w := io.Pipe()
	defer r.Close()
	defer w.Close()
	sendCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- cold.SendAof(sendCtx, replayStreamReader{stream: bufio.NewReader(r), offset: sp.Offset})
	}()
	_, err = w.Write(history.Bytes()[sp.Offset-left:])
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		return s.HGet(root, run+"_offset") == strconv.FormatInt(end, 10)
	}, 5*time.Second, 5*time.Millisecond)
	cancel()
	select {
	case err = <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(3 * time.Second):
		t.Fatal("replay did not stop")
	}
	require.Equal(t, strconv.FormatInt(end, 10), s.HGet(local, run+"_offset"))
	v, err := s.Get(counter)
	require.NoError(t, err)
	require.Equal(t, "16", v)
	recovered, err := NewRedisOutput(cfg).StartPoint(ctx, []string{run})
	require.NoError(t, err)
	require.Equal(t, StartPoint{RunId: run, DbId: 0, Offset: end}, recovered)
}
