//go:build integration

package syncer

import (
	"context"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/checkpoint"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	"github.com/stretchr/testify/require"
)

// Use the owned cluster master because its attached replica keeps an active
// backlog. The same local RDB is usable for the current ID in all three cases.
func TestBisyncSourceValidatesCachedHistory(t *testing.T) {
	addr := os.Getenv("TEST_REDIS_CLUSTER_MASTER_ADDR")
	if addr == "" && os.Getenv("REQUIRE_REDIS_INTEGRATION") != "1" {
		t.Skip("set TEST_REDIS_CLUSTER_MASTER_ADDR to run the replication test")
	}
	require.NotEmpty(t, addr)
	cfg := config.RedisConfig{Addresses: []string{addr}, Type: config.RedisTypeStandalone}
	for _, history := range []string{"current", "previous", "expired"} {
		t.Run(history, func(t *testing.T) {
			ctx := context.Background()
			source, err := redis.NewStandaloneRedis(cfg)
			require.NoError(t, err)
			defer source.Close()
			raw, err := common.Bytes(source.Client().Do("INFO", "replication"))
			require.NoError(t, err)
			info := redis.ParseRedisInfo(raw)
			current, previous := info["master_replid"], info["master_replid2"]
			offset, err := strconv.ParseInt(info["master_repl_offset"], 10, 64)
			require.NoError(t, err)
			secondBoundary, err := strconv.ParseInt(info["second_repl_offset"], 10, 64)
			require.NoError(t, err)
			require.Greater(t, offset+1, secondBoundary)
			require.Equal(t, "1", info["repl_backlog_active"])

			ch := NewMemoryChannel(MemoryConf{InputId: "cached", MaxSize: 1024, LogSize: 64})
			defer ch.Close()
			require.NoError(t, ch.SetRunId(current))
			w, err := ch.NewRdbWriter(strings.NewReader("rdb"), offset, 3)
			require.NoError(t, err)
			w.Start()
			require.NoError(t, w.Wait(ctx))
			require.True(t, ch.IsValidOffset(Offset{RunId: current, Offset: offset}))

			const name = "redis-gunyu-checkpoint-bisync:cached-history"
			origin := current
			if history == "previous" {
				origin = previous
			} else if history == "expired" {
				origin = strings.Repeat("f", 40)
			}
			target := newFakeNamespaceRedis()
			require.NoError(t, checkpoint.SetCheckpoint(target, &checkpoint.CheckpointInfo{
				Key: name, RunId: current, BisyncRootRunID: origin, BisyncGeneration: 1, Offset: offset,
			}))
			output := NewRedisOutput(RedisOutputConfig{
				CheckpointName: name, BisyncEnabled: true, ReplayMode: config.ReplayModeSync, RunId: current, Redis: cfg,
			})
			output.newRedisConn = func(context.Context) (client.Redis, error) { return target, nil }
			input := NewRedisInput(cfg)
			input.SetChannel(ch)
			input.SetOutput(output)
			full, _, _, _, err := input.syncMeta(ctx, source)
			require.NoError(t, err)
			require.Equal(t, history != "current", full)
			left, _ := ch.GetRdb(current)
			if full {
				require.Equal(t, int64(-1), left)
			} else {
				require.Equal(t, offset, left)
			}
		})
	}
}
