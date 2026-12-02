package cmd

import (
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/gin-gonic/gin"
	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/checkpoint"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/stretchr/testify/require"
)

func TestFullsyncPreservesClusterSlotAuthorityOnRootRejection(t *testing.T) {
	sc := controlCommand(t)
	db := miniredis.RunT(t)
	out := clusterTestRedis(db.Addr())
	cfg := config.GetSyncerConfig()
	cfg.Input = &config.InputConfig{Redis: &out}
	cfg.Output = &config.OutputConfig{Redis: &out}
	const run, root = "active", "orders-checkpoint"
	selected := &controlInput{run: run}
	sc.syncers["orders"] = syncerInfo{sync: selected, wait: sc.runWait}
	engine := gin.New()
	sc.httpHandler(engine)
	c, err := client.NewRedis(out)
	require.NoError(t, err)
	defer c.Close()
	tag := checkpoint.BisyncSlotTag(42)
	slotAck := checkpoint.OrdinarySlotCheckpoint(root, 42)
	db.HSet(config.CheckpointKeyHashKey, run, root)
	require.NoError(t, db.Set("{"+tag+"}:orders", "12"))
	for key, offset := range map[string]int64{root: 1000, slotAck: 1100} {
		cp := &checkpoint.CheckpointInfo{Key: key, RunId: run, Version: "1", Offset: offset, Mtime: time.Now().UnixNano()}
		db.HSet(key, cp.KeyValus()...)
	}
	db.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
		if strings.EqualFold(cmd, "command") && len(args) >= 3 && strings.EqualFold(args[0], "getkeys") {
			p.WriteLen(1)
			p.WriteBulk(args[2])
			return true
		}
		if strings.EqualFold(cmd, "hdel") && args[0] == root {
			p.WriteError("NOPERM checkpoint root deletion denied")
			return true
		}
		return false
	})
	before, _, err := checkpoint.GetCheckpoint(c, root, []string{run})
	require.NoError(t, err)
	require.EqualValues(t, 1100, before.Offset)
	controlRoute(t, engine, "/syncer/fullsync?inputs=orders", 500)
	cold, err := client.NewRedis(out)
	require.NoError(t, err)
	defer cold.Close()
	after, _, err := checkpoint.GetCheckpoint(cold, root, []string{run})
	require.NoError(t, err)
	v, err := db.Get("{" + tag + "}:orders")
	require.NoError(t, err)
	t.Logf("HTTP=500 offset_before=%d offset_after=%d root=%q slot_ack=%q resumed=%d paused=%v business=%s",
		before.Offset, after.Offset, db.HGet(root, run+checkpoint.CheckpointOffsetSuffix),
		db.HGet(slotAck, run+checkpoint.CheckpointOffsetSuffix), selected.resumed, selected.paused, v)
	require.Equal(t, before.Offset, after.Offset)
	require.Equal(t, before.RunId, after.RunId)
	require.Equal(t, "1100", db.HGet(slotAck, run+checkpoint.CheckpointOffsetSuffix))
	require.Equal(t, "12", v)
	require.False(t, selected.paused)
	require.Equal(t, 1, selected.resumed)
}

type fullsyncHistoryInput struct {
	controlInput
	ids []string
}

func (s *fullsyncHistoryInput) RunIds() []string                     { return s.ids }
func (s *fullsyncHistoryInput) ResetLocalHistory() ([]string, error) { return s.ids, nil }

func TestFullsyncBatchFailurePreservesHistoryAndPauseOnRetry(t *testing.T) {
	sc := controlCommand(t)
	db := miniredis.RunT(t)
	target := standaloneTestRedis(db.Addr())
	cfg := config.GetSyncerConfig()
	cfg.Input = &config.InputConfig{Redis: &target}
	cfg.Output = &config.OutputConfig{Redis: &target}
	first := &controlInput{run: "first"}
	second := &fullsyncHistoryInput{ids: []string{"current", "previous"}}
	sc.syncers["first"] = syncerInfo{sync: first, wait: sc.runWait}
	sc.syncers["second"] = syncerInfo{sync: second, wait: sc.runWait}
	db.HSet(config.CheckpointKeyHashKey, "first", "a", "current", "b", "previous", "b")
	db.HSet("a", "first_runid", "first", "first_offset", "50")
	db.HSet("b", "previous_runid", "previous", "previous_offset", "90")
	db.DB(2).HSet("b", "current_runid", "current", "current_offset", "100")
	engine := gin.New()
	sc.httpHandler(engine)
	var deny atomic.Bool
	deny.Store(true)
	var attempts atomic.Int32
	db.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
		if strings.EqualFold(cmd, "info") {
			p.WriteBulk("# Keyspace\r\ndb0:keys=3,expires=0\r\ndb2:keys=1,expires=0\r\n")
			return true
		}
		if strings.EqualFold(cmd, "hdel") && args[0] == "b" && deny.Load() && attempts.Add(1) == 2 {
			p.WriteError("NOPERM authoritative checkpoint")
			return true
		}
		return false
	})
	controlRoute(t, engine, "/syncer/pause?inputs=second", 200)
	controlRoute(t, engine, "/syncer/fullsync?inputs=first,second", 500)
	require.True(t, first.paused)
	require.True(t, second.paused)
	require.Zero(t, first.resumed)
	require.Zero(t, second.resumed)
	cold, err := client.NewRedis(target)
	require.NoError(t, err)
	defer cold.Close()
	cp, selectedDB, err := checkpoint.GetCheckpoint(cold, "b", second.ids)
	require.NoError(t, err)
	require.Equal(t, "current", cp.RunId)
	require.EqualValues(t, 100, cp.Offset)
	require.Equal(t, 2, selectedDB)
	require.Empty(t, db.HGet("a", "first_offset"))
	require.Empty(t, db.HGet("b", "previous_offset"))

	deny.Store(false)
	controlRoute(t, engine, "/syncer/fullsync?inputs=first,second", 200)
	require.Equal(t, 1, first.resumed)
	require.False(t, first.paused)
	require.True(t, second.paused)
	require.Zero(t, second.resumed)
	cp, _, err = checkpoint.GetCheckpoint(cold, "b", second.ids)
	require.NoError(t, err)
	require.EqualValues(t, -1, cp.Offset)
}

func TestFullsyncLostFinalHDELReplyLeavesCompleteResetAndHoldsInput(t *testing.T) {
	sc := controlCommand(t)
	db := miniredis.RunT(t)
	target := standaloneTestRedis(db.Addr())
	cfg := config.GetSyncerConfig()
	cfg.Input = &config.InputConfig{Redis: &target}
	cfg.Output = &config.OutputConfig{Redis: &target}
	selected := &fullsyncHistoryInput{ids: []string{"current", "previous"}}
	sc.syncers["source"] = syncerInfo{sync: selected, wait: sc.runWait}
	db.HSet(config.CheckpointKeyHashKey, "current", "new-root", "previous", "old-root")
	db.HSet("old-root", "previous_runid", "previous", "previous_offset", "90")
	db.HSet("new-root", "current_runid", "current", "current_offset", "100")
	var dropped atomic.Bool
	db.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
		if strings.EqualFold(cmd, "hdel") && args[0] == "new-root" && dropped.CompareAndSwap(false, true) {
			for _, field := range args[1:] {
				db.HDel("new-root", field)
			}
			p.Close()
			return true
		}
		return controlKeyspace(p, cmd, args...)
	})
	engine := gin.New()
	sc.httpHandler(engine)
	controlRoute(t, engine, "/syncer/fullsync?inputs=source", 500)
	require.True(t, dropped.Load())
	require.True(t, selected.paused)
	require.Zero(t, selected.resumed)
	cold, err := client.NewRedis(target)
	require.NoError(t, err)
	defer cold.Close()
	for _, key := range []string{"new-root", "old-root"} {
		cp, _, err := checkpoint.GetCheckpoint(cold, key, selected.ids)
		require.NoError(t, err)
		require.EqualValues(t, -1, cp.Offset)
	}
	controlRoute(t, engine, "/syncer/fullsync?inputs=source", 200)
	require.False(t, selected.paused)
	require.Equal(t, 1, selected.resumed)
}
