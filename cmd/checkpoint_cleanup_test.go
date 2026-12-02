package cmd

import (
	"context"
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
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	"github.com/stretchr/testify/require"
)

func TestClusterCheckpointCleanupPropagatesRejectedDelete(t *testing.T) {
	sc := controlCommand(t)
	db := miniredis.RunT(t)
	cfg := config.GetSyncerConfig()
	out := clusterTestRedis(db.Addr())
	cfg.Output = &config.OutputConfig{Redis: &out}
	cfg.Input = &config.InputConfig{Redis: &out}
	selected := &controlInput{run: "active"}
	sc.syncers["source"] = syncerInfo{sync: selected, wait: sc.runWait}
	var deny atomic.Bool
	deny.Store(true)
	require.NoError(t, db.Set("business", "12"))
	db.HSet("cp", "other_offset", "99")
	db.HSet(config.CheckpointKeyHashKey, "active", "cp")
	db.HSet("cp", "active_runid", "active", "active_offset", "53")
	db.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
		if strings.EqualFold(cmd, "command") && len(args) >= 3 && strings.EqualFold(args[0], "getkeys") {
			p.WriteLen(1)
			p.WriteBulk(args[2])
			return true
		}
		if deny.Load() && strings.EqualFold(cmd, "hdel") {
			p.WriteError("NOPERM checkpoint deletion denied")
			return true
		}
		return false
	})
	err := sc.delCheckpoints(context.Background(), []string{"source"})
	require.Equal(t, "53", db.HGet("cp", "active_offset"))
	require.ErrorContains(t, err, "NOPERM", "target kept offset 53 after rejecting HDEL")

	var redisErr common.RedisError
	require.ErrorAs(t, err, &redisErr)
	engine := gin.New()
	sc.httpHandler(engine)
	controlRoute(t, engine, "/syncer/fullsync?inputs=source", 500)
	require.False(t, selected.paused)
	require.Equal(t, 1, selected.resumed)
	require.Equal(t, "53", db.HGet("cp", "active_offset"))
	require.Equal(t, "cp", db.HGet(config.CheckpointKeyHashKey, "active"))
	deny.Store(false)
	for i := 0; i < 2; i++ {
		controlRoute(t, engine, "/syncer/fullsync?inputs=source", 200)
		require.Empty(t, db.HGet("cp", "active_offset"))
		require.Equal(t, "99", db.HGet("cp", "other_offset"))
		require.Equal(t, "cp", db.HGet(config.CheckpointKeyHashKey, "active"))
		value, err := db.Get("business")
		require.NoError(t, err)
		require.Equal(t, "12", value)
	}
}

func TestCheckpointCleanupRetriesAfterPartialDBDeletion(t *testing.T) {
	dst := miniredis.RunT(t)
	for _, db := range []int{0, 2} {
		dst.DB(db).HSet("cp", "active_offset", "53", "active_runid", "active", "other_offset", "99")
	}
	dst.HSet(config.CheckpointKeyHashKey, "active", "cp")
	var deletes atomic.Int32
	dst.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
		switch {
		case strings.EqualFold(cmd, "info"):
			p.WriteBulk("# Keyspace\r\ndb0:keys=2,expires=0\r\ndb2:keys=1,expires=0\r\n")
		case strings.EqualFold(cmd, "hdel") && deletes.Add(1) == 2:
			p.WriteError("NOPERM second database")
		default:
			return false
		}
		return true
	})
	cli, err := client.NewRedis(standaloneTestRedis(dst.Addr()))
	require.NoError(t, err)
	defer cli.Close()
	require.ErrorContains(t, checkpoint.DelCheckpoint(cli, "cp", "active"), "NOPERM")
	require.ElementsMatch(t, []string{"", "53"}, []string{dst.DB(0).HGet("cp", "active_offset"), dst.DB(2).HGet("cp", "active_offset")})
	for i := 0; i < 2; i++ {
		require.NoError(t, checkpoint.DelCheckpoint(cli, "cp", "active"))
	}
	for _, db := range []int{0, 2} {
		require.Empty(t, dst.DB(db).HGet("cp", "active_offset"))
		require.Equal(t, "99", dst.DB(db).HGet("cp", "other_offset"))
	}
	require.Equal(t, "cp", dst.HGet(config.CheckpointKeyHashKey, "active"))
}

func TestStorageGCScanErrorPreservesFreshRecoveryAlias(t *testing.T) {
	for _, reject := range []bool{false, true} {
		name := "healthy"
		if reject {
			name = "scan_failed"
		}
		t.Run(name, func(t *testing.T) {
			sc := controlCommand(t)
			src, dst := miniredis.RunT(t), miniredis.RunT(t)
			src.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
				if strings.EqualFold(cmd, "info") {
					p.WriteBulk("role:master\r\nmaster_replid:current\r\n")
					return true
				}
				return false
			})
			dst.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
				if reject && strings.EqualFold(cmd, "info") {
					p.WriteError("ERR keyspace unavailable")
					return true
				}
				return controlKeyspace(p, cmd, args...)
			})
			in, out := standaloneTestRedis(src.Addr()), standaloneTestRedis(dst.Addr())
			cfg := config.GetSyncerConfig()
			cfg.Input = &config.InputConfig{Redis: &in}
			cfg.Output = &config.OutputConfig{Redis: &out}
			cfg.Channel = &config.ChannelConfig{Type: config.ChannelTypeMemory, StaleCheckpointDuration: 24 * time.Hour}
			cp := checkpoint.CheckpointInfo{Key: "recovery", RunId: "recent", Offset: 320, Version: "1", Mtime: time.Now().UnixNano()}
			dst.HSet(config.CheckpointKeyHashKey, cp.RunId, cp.Key)
			dst.HSet(cp.Key, cp.KeyValus()...)
			engine := gin.New()
			sc.httpHandler(engine)
			controlRoute(t, engine, "/storage/gc", 200)
			require.Equal(t, "320", dst.HGet(cp.Key, cp.OffsetKey()))
			require.Equal(t, cp.Key, dst.HGet(config.CheckpointKeyHashKey, cp.RunId), "a fresh checkpoint must remain discoverable after GC")
			dst.Server().SetPreHook(controlKeyspace)
			cli, err := client.NewRedis(out)
			require.NoError(t, err)
			defer cli.Close()
			namespace, runID, err := checkpoint.GetCheckpointHash(cli, []string{"current", "recent"})
			require.NoError(t, err)
			require.Equal(t, "recent", runID)
			restored, _, err := checkpoint.GetCheckpoint(cli, namespace, []string{runID})
			require.NoError(t, err)
			require.EqualValues(t, 320, restored.Offset)
		})
	}
}

func TestStaleCheckpointRechecksRootBeforeDeletion(t *testing.T) {
	for _, tc := range []struct{ field, value string }{
		{"run_offset", "9007199254740993"},
		{"run_mtime", "2"},
		{"run_bisync_generation", "1"},
		{checkpoint.ReplayPendingPrefix + "run", "pending"},
	} {
		t.Run(tc.field, func(t *testing.T) {
			dst := miniredis.RunT(t)
			dst.HSet("cp", "run_runid", "run", "run_offset", "9007199254740992", "run_mtime", "1")
			var refreshed atomic.Bool
			dst.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
				if strings.EqualFold(cmd, "eval") && refreshed.CompareAndSwap(false, true) {
					dst.HSet("cp", tc.field, tc.value)
				}
				return controlKeyspace(p, cmd, args...)
			})
			cli, err := client.NewRedis(standaloneTestRedis(dst.Addr()))
			require.NoError(t, err)
			defer cli.Close()
			total, deleted, err := checkpoint.DelStaleCheckpoint(cli, "cp", "run", time.Hour, false)
			require.NoError(t, err)
			require.Equal(t, 1, total)
			require.Zero(t, deleted)
			require.True(t, refreshed.Load())
			require.Equal(t, tc.value, dst.HGet("cp", tc.field))
			require.Equal(t, "run", dst.HGet("cp", "run_runid"))
		})
	}
}

func TestGCReportsRejectedRootDeletion(t *testing.T) {
	dst := miniredis.RunT(t)
	dst.HSet("cp", "run_runid", "run", "run_offset", "53")
	dst.HSet(config.CheckpointKeyHashKey, "run", "cp")
	dst.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
		if strings.EqualFold(cmd, "hdel") {
			p.WriteError("NOPERM checkpoint deletion denied")
			return true
		}
		return controlKeyspace(p, cmd, args...)
	})
	cli, err := client.NewRedis(standaloneTestRedis(dst.Addr()))
	require.NoError(t, err)
	defer cli.Close()
	total, removed, err := checkpoint.DelStaleCheckpoint(cli, "cp", "run", time.Hour, false)
	require.ErrorContains(t, err, "NOPERM")
	require.Equal(t, 1, total)
	require.Zero(t, removed)
	require.Equal(t, "53", dst.HGet("cp", "run_offset"))
	require.Equal(t, "cp", dst.HGet(config.CheckpointKeyHashKey, "run"))
}
