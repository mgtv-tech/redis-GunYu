//go:build integration

package syncer

import (
	"bytes"
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/mgtv-tech/redis-GunYu/pkg/rdb"
	"github.com/mgtv-tech/redis-GunYu/pkg/rdbrestore"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	"github.com/mgtv-tech/redis-GunYu/pkg/util"
	"github.com/stretchr/testify/require"
)

// Reject the compact restore to force the fallback deterministically. Expanded
// commands, LRANGE and PTTL all go to the runner's Redis instance.
type badFormatRestoreClient struct {
	client.Redis
	rejected bool
}

func TestRdbHashFieldExpiryRealRedis(t *testing.T) {
	addr := checkRepliesRedisAddr()
	if !isCheckRepliesRedisAvailable(addr) {
		if os.Getenv("REQUIRE_REDIS_INTEGRATION") == "1" {
			t.Fatalf("Redis not available at %s", addr)
		}
		t.Skipf("Redis not available at %s", addr)
	}
	conn := newCheckRepliesRedisConn(t, addr)
	t.Cleanup(func() { _ = conn.Close() })
	version, err := redis.GetRedisVersion(conn)
	require.NoError(t, err)
	if !util.VersionGE(version, "7.4", util.VersionMinor) {
		if os.Getenv("REQUIRE_REDIS_INTEGRATION") == "1" {
			t.Fatalf("hash field expiration requires Redis 7.4 or newer, got %s", version)
		}
		t.Skipf("hash field expiration is unavailable in Redis %s", version)
	}

	for _, tc := range []struct {
		name    string
		value   string
		rdbType byte
	}{
		{"listpack", "short", rdb.RdbTypeHashListpackEx},
		{"hashtable", strings.Repeat("x", 128), rdb.RdbTypeHashMetadata},
	} {
		t.Run(tc.name, func(t *testing.T) {
			keys := checkRepliesKeys(t, "hfe", 4)
			t.Cleanup(func() { cleanupCheckRepliesKeys(t, conn, keys...) })
			_, err := common.Int(conn.Do("HSET", keys[0], "timed", tc.value, "persist", "kept"))
			require.NoError(t, err)
			millis := time.Now().Add(5 * time.Minute).UnixMilli()
			keyExpiry := millis + 30_000
			reply, err := common.Ints(conn.Do("HPEXPIREAT", keys[0], millis, "FIELDS", 1, "timed"))
			require.NoError(t, err)
			require.Equal(t, []int{1}, reply)
			dump, err := common.Bytes(conn.Do("DUMP", keys[0]))
			require.NoError(t, err)
			require.Greater(t, len(dump), 11)
			require.Equal(t, tc.rdbType, dump[0])
			for i, path := range []string{"restore", "commands", "fallback"} {
				t.Run(path, func(t *testing.T) {
					key := keys[i+1]
					sourceKey := strings.Replace(key, ":hfe:", ":{hfe}:", 1)
					t.Cleanup(func() { cleanupCheckRepliesKeys(t, conn, sourceKey) })
					require.Less(t, len(sourceKey), 64)
					input := append([]byte("REDIS0012"), dump[0], byte(len(sourceKey)))
					input = append(input, sourceKey...)
					input = append(input, dump[1:len(dump)-10]...)
					loader := rdb.NewLoader(bytes.NewReader(input))
					require.NoError(t, loader.Header())
					entry, err := loader.Next()
					require.NoError(t, err)
					rebuiltDump := entry.DumpValue()
					require.Len(t, rebuiltDump, len(dump))
					require.Equal(t, dump[:len(dump)-10], rebuiltDump[:len(rebuiltDump)-10])
					entry.ExpireAt = uint64(keyExpiry)

					replay := rdbrestore.RdbReplay{
						Client: conn, RedisVersion: version, EnableRestore: path != "commands",
						MaxProtoBulkLen: 1 << 20, KeyExists: "replace", ReplaceHashTag: true,
					}
					fallback := &badFormatRestoreClient{Redis: conn}
					if path == "fallback" {
						replay.Client = fallback
					}
					require.NoError(t, replay.Replay(entry))
					require.Equal(t, path == "fallback", fallback.rejected)

					values, err := common.Strings(conn.Do("HMGET", key, "timed", "persist"))
					require.NoError(t, err)
					require.Equal(t, []string{tc.value, "kept"}, values)
					expiry, err := common.Ints(conn.Do("HPEXPIRETIME", key, "FIELDS", 2, "timed", "persist"))
					require.NoError(t, err)
					require.Equal(t, []int{int(millis), -1}, expiry)
					actualKeyExpiry, err := common.Int64(conn.Do("PEXPIRETIME", key))
					require.NoError(t, err)
					require.InDelta(t, keyExpiry, actualKeyExpiry, 1000)
				})
			}
		})
	}
}

func (c *badFormatRestoreClient) Do(cmd string, args ...interface{}) (interface{}, error) {
	if strings.EqualFold(cmd, "restore") {
		c.rejected = true
		return nil, errors.New("Bad data format")
	}
	return c.Redis.Do(cmd, args...)
}

func TestOrdinaryReplayTTLRealRedis(t *testing.T) {
	addr := checkRepliesRedisAddr()
	if !isCheckRepliesRedisAvailable(addr) {
		if os.Getenv("REQUIRE_REDIS_INTEGRATION") == "1" {
			t.Fatalf("Redis not available at %s", addr)
		}
		t.Skipf("Redis not available at %s", addr)
	}
	conn := newCheckRepliesRedisConn(t, addr)
	t.Cleanup(func() { _ = conn.Close() })
	version, err := redis.GetRedisVersion(conn)
	if err != nil {
		t.Fatalf("read Redis version: %v", err)
	}

	for _, tc := range []struct {
		name       string
		maxBulkLen int
	}{
		{name: "restore", maxBulkLen: 128},
		{name: "commands", maxBulkLen: 1},
		{name: "fallback", maxBulkLen: 128},
	} {
		t.Run(tc.name, func(t *testing.T) {
			key := checkRepliesKeys(t, "a2-"+tc.name, 1)[0]
			t.Cleanup(func() { cleanupCheckRepliesKeys(t, conn, key) })

			// RDB list with a length-prefixed key and two one-byte values.
			if len(key) >= 64 {
				t.Fatalf("fixture key is too long for a six-bit RDB length: %q", key)
			}
			input := append([]byte("REDIS0011"), rdb.RdbTypeList, byte(len(key)))
			input = append(input, key...)
			input = append(input, 2, 1, 'a', 1, 'b')
			loader := rdb.NewLoader(bytes.NewReader(input))
			if err := loader.Header(); err != nil {
				t.Fatalf("read RDB header: %v", err)
			}
			entry, err := loader.Next()
			if err != nil || entry == nil {
				t.Fatalf("read RDB list: entry=%v, err=%v", entry, err)
			}

			replay := rdbrestore.RdbReplay{
				Client: conn, RedisVersion: version, EnableRestore: true,
				MaxProtoBulkLen: tc.maxBulkLen, KeyExists: "error",
			}
			const lifetime = time.Minute
			fallback := &badFormatRestoreClient{Redis: conn}
			if tc.name == "fallback" {
				replay.Client = fallback
			}
			start := time.Now()
			entry.ExpireAt = uint64(start.Add(lifetime).UnixMilli())
			if err := replay.Replay(entry); err != nil {
				t.Fatalf("Replay: %v", err)
			}
			if tc.name == "fallback" && !fallback.rejected {
				t.Fatal("expected RESTORE to enter the bad-format fallback")
			}
			values, err := common.Strings(conn.Do("LRANGE", key, 0, -1))
			if want := []string{"a", "b"}; err != nil || !reflect.DeepEqual(values, want) {
				t.Errorf("LRANGE %s = %q, err=%v, want %q", key, values, err, want)
			}
			ttl, err := common.Int64(conn.Do("PTTL", key))
			maxTTL := lifetime.Milliseconds()
			minTTL := maxTTL - time.Since(start).Milliseconds() - 1
			if err != nil || ttl <= 0 || ttl < minTTL || ttl > maxTTL {
				t.Fatalf("PTTL %s = %d ms, err=%v, want positive and in [%d, %d] ms", key, ttl, err, minTTL, maxTTL)
			}
			t.Logf("Redis %s: LRANGE = %q, PTTL = %d ms", version, values, ttl)
		})
	}
}
