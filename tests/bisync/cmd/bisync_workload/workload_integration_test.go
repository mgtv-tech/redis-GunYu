//go:build integration && coverage_workload

package main

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	"github.com/mgtv-tech/redis-GunYu/tests/internal/workloadtest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBisyncStructuresSmallRealRedis(t *testing.T) {
	workloadtest.Child(main)
	leftAddr := workloadtest.Seed(t, "NEXT_COVERAGE_CLUSTER_ADDR")
	rightAddr := workloadtest.Seed(t, "NEXT_COVERAGE_CLUSTER_RIGHT_ADDR")
	require.NotEqual(t, leftAddr, rightAddr)
	left, err := newClusterWriter("left", leftAddr)
	require.NoError(t, err)
	defer left.close()
	right, err := newClusterWriter("right", rightAddr)
	require.NoError(t, err)
	defer right.close()
	prefix := fmt.Sprintf("coverage:structures:%d", time.Now().UnixNano())
	check := func(w *clusterWriter, other, prefix string, stats sideSummary) {
		t.Helper()
		require.Equal(t, 1, stats.Iterations)
		require.Zero(t, stats.TransientRetries)
		require.Equal(t, 11, stats.UniqueKeys)
		require.Equal(t, map[string]int{"set": 3, "hset": 3, "rpush": 3, "sadd": 3, "zadd": 3, "del": 1}, stats.Commands)
		base := prefix + ":structures:" + w.name + ":"
		r := workloadtest.Reader{T: t, CLI: w.cli}
		require.Equal(t, "plain-"+w.name, r.String("GET", base+"string"))
		require.Equal(t, strings.Repeat(w.name+"-payload", 2)[:16], r.String("GET", base+"big-string"))
		require.Equal(t, map[string]string{"f1": "v1", "f2": "v2", "f3": "v3"}, r.Hash(base+"hash"))
		require.Equal(t, []string{"a", "b", "c", "d"}, r.Strings("LRANGE", base+"list", 0, -1))
		require.ElementsMatch(t, []string{"red", "blue", "green"}, r.Strings("SMEMBERS", base+"set"))
		require.Equal(t, []string{"one", "1", "two", "2", "three", "3"}, r.Strings("ZRANGE", base+"zset", 0, -1, "WITHSCORES"))
		hash := r.Hash(base + "big-hash")
		list := r.Strings("LRANGE", base+"big-list", 0, -1)
		set := r.Strings("SMEMBERS", base+"big-set")
		sort.Strings(set)
		zset := r.Strings("ZRANGE", base+"big-zset", 0, -1, "WITHSCORES")
		require.Len(t, hash, 129, base+"big-hash")
		require.Len(t, list, 257, base+"big-list")
		require.Len(t, set, 257, base+"big-set")
		require.Len(t, zset, 258, base+"big-zset")
		for i := 0; i < 129; i++ {
			field := fmt.Sprintf("field:%04d", i)
			require.Equal(t, fmt.Sprintf("value:%04d", i), hash[field], base+"big-hash "+field)
			require.Equal(t, fmt.Sprintf("member:%05d", i), zset[2*i], "%sbig-zset member %d", base, i)
			require.Equal(t, strconv.Itoa(i), zset[2*i+1], "%sbig-zset score %d", base, i)
		}
		for i := 0; i < 257; i++ {
			require.Equal(t, fmt.Sprintf("item:%05d", i), list[i], "%sbig-list index %d", base, i)
			require.Equal(t, fmt.Sprintf("member:%05d", i), set[i], "%sbig-set member %d", base, i)
		}
		require.Zero(t, r.Int("EXISTS", base+"delete-me"))
		for _, suffix := range []string{"string", "big-string", "hash", "big-hash", "list", "big-list", "set", "big-set", "zset", "big-zset", "delete-me"} {
			key := prefix + ":structures:" + other + ":" + suffix
			require.Zero(t, r.Int("EXISTS", key), key)
		}
		t.Logf("verified %s stats=%+v", base, stats)
	}
	require.NoError(t, runStructures(left, right, prefix, 16, 129, 257, 257, 129))
	check(left, "right", prefix, left.stats.snapshot())
	check(right, "left", prefix, right.stats.snapshot())
	prefix += ":cli"
	report := workloadtest.RunCLI[workloadSummary](t, "-scenario", "structures", "-left-addrs", leftAddr, "-right-addrs", rightAddr, "-prefix", prefix, "-big-string-bytes", "16", "-big-hash-fields", "129", "-big-list-items", "257", "-big-set-members", "257", "-big-zset-members", "129")
	require.Equal(t, "structures", report.Scenario)
	require.Equal(t, prefix, report.Prefix)
	require.False(t, report.StartedAt.IsZero())
	require.False(t, report.FinishedAt.Before(report.StartedAt))
	require.Len(t, report.Sides, 2)
	check(left, "right", prefix, report.Sides["left"])
	check(right, "left", prefix, report.Sides["right"])
}

func TestBisyncRejectedWriteReportRealRedis(t *testing.T) {
	addr := workloadtest.Seed(t, "NEXT_COVERAGE_CLUSTER_ADDR")
	w, err := newClusterWriter("left", addr)
	require.NoError(t, err)
	defer w.close()
	key := fmt.Sprintf("workload:reject:bisync:%d", time.Now().UnixNano())
	require.NoError(t, common.StringIsOk(w.cli.Do("SET", key, "not-a-number")))
	err = w.do("incrby", key, "2")
	n := w.stats.snapshot().Commands["incrby"]
	v, e := common.String(w.cli.Do("GET", key))
	require.NoError(t, e)
	require.Equal(t, "not-a-number", v)
	t.Logf("command error=%v, counted successes=%d, stored value=%q", err, n, v)
	assert.Error(t, err)
	assert.Zero(t, n)
	require.NoError(t, common.StringIsOk(w.cli.Do("SET", key, "0")))
	require.NoError(t, w.do("incrby", key, "2"))
	value, err := common.Int(w.cli.Do("GET", key))
	require.NoError(t, err)
	require.Equal(t, 2, value)
	require.Equal(t, 1, w.stats.snapshot().Commands["incrby"])
}
