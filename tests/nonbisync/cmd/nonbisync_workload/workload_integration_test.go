//go:build integration && coverage_workload

package main

import (
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	"github.com/mgtv-tech/redis-GunYu/tests/internal/workloadtest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNonbisyncRichSmallRealRedis(t *testing.T) {
	workloadtest.Child(main)
	addr := workloadtest.Seed(t, "NEXT_COVERAGE_CLUSTER_ADDR")
	w, err := newClusterWriter([]string{addr})
	require.NoError(t, err)
	defer w.close()
	prefix := fmt.Sprintf("coverage:rich:%d", time.Now().UnixNano())
	check := func(prefix string, stats sideSummary) {
		t.Helper()
		require.Equal(t, 1, stats.Iterations)
		require.Zero(t, stats.TransientRetries)
		require.Equal(t, 22, stats.UniqueKeys)
		require.Equal(t, map[string]int{"set": 9, "incrby": 1, "hset": 2, "rpush": 3, "sadd": 2, "zadd": 2, "xadd": 2, "del": 1, "persist": 1, "multi": 1, "hincrby": 1, "exec": 1, "eval": 1}, stats.Commands)
		r := workloadtest.Reader{T: t, CLI: w.cli}
		base := prefix + ":stable:rich:0000:"
		require.Equal(t, "alpha:0000", r.String("GET", base+"string"))
		require.Equal(t, "1", r.String("GET", base+"counter"))
		require.Equal(t, map[string]string{"f1": "v1", "f2": "v2", "seq": "0"}, r.Hash(base+"hash"))
		require.Equal(t, []string{"a", "b", "c", "seq:0000"}, r.Strings("LRANGE", base+"list", 0, -1))
		require.ElementsMatch(t, []string{"red", "blue", "green", "seq:0000"}, r.Strings("SMEMBERS", base+"set"))
		scores := []string{"negative", "-1", "zero", "0", "large", "9007199254740991"}
		require.Equal(t, scores, r.Strings("ZRANGE", base+"zset", 0, -1, "WITHSCORES"))
		require.Zero(t, r.Int("EXISTS", base+"delete-me"))
		records, err := common.Values(w.cli.Do("XRANGE", base+"stream", "-", "+"))
		require.NoError(t, err)
		require.Len(t, records, 2)
		var previous [2]uint64
		for i, record := range records {
			fields, err := common.Values(record, nil)
			require.NoError(t, err)
			require.Len(t, fields, 2)
			raw, err := common.String(fields[0], nil)
			require.NoError(t, err)
			parts := strings.Split(raw, "-")
			require.Len(t, parts, 2)
			var id [2]uint64
			for j, p := range parts {
				id[j], err = strconv.ParseUint(p, 10, 64)
				require.NoError(t, err)
			}
			require.True(t, id[0] > previous[0] || id[0] == previous[0] && id[1] > previous[1], "stream IDs %v then %v", previous, id)
			previous = id
			entry, err := common.StringMap(fields[1], nil)
			require.NoError(t, err)
			require.Equal(t, map[string]string{"side": "source", "seq": strconv.Itoa(i)}, entry)
		}
		base = prefix + ":stable:boundary:000000:"
		require.Equal(t, "", r.String("GET", base+"empty-string"))
		require.Equal(t, []byte{'b', 0, 'i', 0, 'n'}, []byte(r.String("GET", base+"binary-string")))
		require.Equal(t, "boundary-000000b", r.String("GET", base+"large-string"))
		require.Equal(t, "long-key-value", r.String("GET", base+strings.Repeat("long-key-", 32)[:256]))
		require.Equal(t, map[string]string{"": "empty-field", "long-field-" + strings.Repeat("f", 128): strings.Repeat("hash-value-", 100)[:1024]}, r.Hash(base+"hash"))
		require.Equal(t, []string{"", "first", strings.Repeat("list-value-", 100)[:1024], "last"}, r.Strings("LRANGE", base+"list", 0, -1))
		require.ElementsMatch(t, []string{"", "member", strings.Repeat("set-member-", 50)[:512]}, r.Strings("SMEMBERS", base+"set"))
		require.Equal(t, scores, r.Strings("ZRANGE", base+"zset", 0, -1, "WITHSCORES"))
		base = prefix + ":stable:txn:{txn-0000}:000000:"
		require.Equal(t, "txn:000000", r.String("GET", base+"string"))
		require.Equal(t, map[string]string{"counter": "1"}, r.Hash(base+"hash"))
		require.Equal(t, []string{"txn-item:000000"}, r.Strings("LRANGE", base+"list", 0, -1))
		require.Equal(t, "eval:000000", r.String("GET", prefix+":stable:script:000000:eval"))
		base = prefix + ":volatile:000000:"
		require.Equal(t, "persist-me", r.String("GET", base+"ttl-persist"))
		require.Equal(t, -1, r.Int("PTTL", base+"ttl-persist"))
		// Keep Redis errors distinct from successful expiry.
		deadline := time.Now().Add(5 * time.Second)
		for r.Int("EXISTS", base+"ttl-short") != 0 {
			require.True(t, time.Now().Before(deadline), "key %s did not expire", base+"ttl-short")
			time.Sleep(25 * time.Millisecond)
		}
		t.Logf("verified %s writer=%+v", prefix, stats)
	}
	require.NoError(t, runRich(w, prefix, 1, 16))
	check(prefix, w.stats.snapshot())
	prefix += ":cli"
	report := workloadtest.RunCLI[workloadSummary](t, "-scenario", "rich", "-addrs", addr, "-prefix", prefix, "-key-space", "1", "-big-string-bytes", "16")
	require.Equal(t, "rich", report.Scenario)
	require.Equal(t, prefix, report.Prefix)
	require.False(t, report.StartedAt.IsZero())
	require.False(t, report.FinishedAt.Before(report.StartedAt))
	check(prefix, report.Writer)
}

func TestNonbisyncRejectedWriteReportRealRedis(t *testing.T) {
	addr := workloadtest.Seed(t, "NEXT_COVERAGE_CLUSTER_ADDR")
	w, err := newClusterWriter([]string{addr})
	require.NoError(t, err)
	defer w.close()
	key := fmt.Sprintf("workload:reject:nonbisync:%d", time.Now().UnixNano())
	require.NoError(t, common.StringIsOk(w.cli.Do("SET", key, "not-a-number")))
	err = w.do("eval", "return redis.call('incr',KEYS[1])", "1", key)
	n := w.stats.snapshot().Commands["eval"]
	v, e := common.String(w.cli.Do("GET", key))
	require.NoError(t, e)
	require.Equal(t, "not-a-number", v)
	t.Logf("command error=%v, counted successes=%d, stored value=%q", err, n, v)
	assert.Error(t, err)
	assert.Zero(t, n)
	require.NoError(t, common.StringIsOk(w.cli.Do("SET", key, "0")))
	require.NoError(t, w.do("eval", "return redis.call('incr',KEYS[1])", "1", key))
	value, err := common.Int(w.cli.Do("GET", key))
	require.NoError(t, err)
	require.Equal(t, 1, value)
	require.Equal(t, 1, w.stats.snapshot().Commands["eval"])
}
