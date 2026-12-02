//go:build integration

package syncer

import (
	"context"
	"os"
	"testing"

	"github.com/mgtv-tech/redis-GunYu/pkg/rdb"
	"github.com/mgtv-tech/redis-GunYu/pkg/rdbrestore"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis"
	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func TestStreamGroupResumesAfterRDBRestore(t *testing.T) {
	addr := os.Getenv("TEST_REDIS_ADDR")
	if addr == "" && os.Getenv("REQUIRE_REDIS_INTEGRATION") != "1" {
		t.Skip("requires the integration runner's standalone Redis")
	}
	require.NotEmpty(t, addr)
	conn := newCheckRepliesRedisConn(t, addr)
	t.Cleanup(func() { _ = conn.Close() })
	version, err := redis.GetRedisVersion(conn)
	require.NoError(t, err)
	reader := goredis.NewClient(&goredis.Options{Addr: addr})
	t.Cleanup(func() { _ = reader.Close() })

	// The Redis 7.4.1 fixture contains one delivered entry, one deleted
	// entry, and one unread entry in the same group.
	f, err := os.Open("../pkg/rdb/testdata/shard-7.4.1.rdb")
	require.NoError(t, err)
	defer f.Close()
	loader := rdb.NewLoader(f, rdb.WithTargetRedisVersion(version))
	require.NoError(t, loader.Header())
	var stream *rdb.BinEntry
	for {
		entry, err := loader.Next()
		require.NoError(t, err)
		if entry == nil {
			break
		}
		if string(entry.Key) == "stream:{shard}" {
			stream = entry
		}
	}
	require.NoError(t, loader.Footer())
	require.NotNil(t, stream)

	for _, path := range []string{"restore_enabled", "commands", "bad_format_fallback"} {
		t.Run(path, func(t *testing.T) {
			key := checkRepliesKeys(t, "stream", 1)[0]
			t.Cleanup(func() { cleanupCheckRepliesKeys(t, conn, key) })
			// Rewrite the fixture's fixed key for both RESTORE and expanded commands.
			entry := *stream
			entry.Key = []byte(key)
			replay := rdbrestore.RdbReplay{
				Client: conn, RedisVersion: version, EnableRestore: path != "commands",
				MaxProtoBulkLen: 1 << 20, KeyExists: "error", ReplaceHashTag: true,
			}
			fallback := &badFormatRestoreClient{Redis: conn}
			if path == "bad_format_fallback" {
				replay.Client = fallback
			}
			require.NoError(t, replay.Replay(&entry))
			require.Equal(t, path == "bad_format_fallback", fallback.rejected)

			ctx := context.Background()
			all, err := reader.XRange(ctx, key, "-", "+").Result()
			require.NoError(t, err)
			want := []goredis.XMessage{
				{ID: "1-0", Values: map[string]interface{}{"value": "dupe"}},
				{ID: "3-0", Values: map[string]interface{}{"kind": "final"}},
			}
			require.Equal(t, want, all)
			groups, err := reader.XInfoGroups(ctx, key).Result()
			require.NoError(t, err)
			require.Len(t, groups, 1)
			require.Equal(t, "readers", groups[0].Name)
			require.Equal(t, "1-0", groups[0].LastDeliveredID)
			pending, err := reader.XPendingExt(ctx, &goredis.XPendingExtArgs{
				Stream: key, Group: "readers", Start: "-", End: "+", Count: 10,
			}).Result()
			require.NoError(t, err)
			require.Len(t, pending, 1)
			require.Equal(t, "1-0", pending[0].ID)
			require.Equal(t, "alice", pending[0].Consumer)
			require.EqualValues(t, 1, pending[0].RetryCount)

			next, err := reader.XReadGroup(ctx, &goredis.XReadGroupArgs{
				Group: "readers", Consumer: "bob", Streams: []string{key, ">"}, Block: -1,
			}).Result()
			require.NoError(t, err)
			require.Equal(t, []goredis.XStream{{Stream: key, Messages: want[1:]}}, next)
			acked, err := reader.XAck(ctx, key, "readers", "1-0", "3-0").Result()
			require.NoError(t, err)
			require.EqualValues(t, 2, acked)
			remaining, err := reader.XPending(ctx, key, "readers").Result()
			require.NoError(t, err)
			require.Zero(t, remaining.Count)
		})
	}
}
