//go:build integration

package cmd

import (
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/checkpoint"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	usync "github.com/mgtv-tech/redis-GunYu/pkg/sync"
	"github.com/stretchr/testify/require"
)

func integrationLoopback(t *testing.T, variable string) string {
	t.Helper()
	addr := os.Getenv(variable)
	host, _, err := net.SplitHostPort(addr)
	require.NoError(t, err, "%s=%q", variable, addr)
	require.True(t, net.ParseIP(host).IsLoopback(), "%s=%q", variable, addr)
	return addr
}

type checkpointHTTPFixture struct {
	cli         client.Redis
	cmd         *SyncerCmd
	engine      *gin.Engine
	dir, prefix string
}

func newCheckpointHTTPFixture(t *testing.T) *checkpointHTTPFixture {
	t.Helper()
	addr := integrationLoopback(t, "TEST_REDIS_STANDALONE_ADDR")
	node := &config.RedisConfig{Type: config.RedisTypeStandalone, Addresses: config.SliceString{addr}}
	require.NoError(t, redis.FixTopology(node))
	cli, err := client.NewRedis(*node)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cli.Close()) })
	// GC examines every alias on this instance. Match the live server to the
	// standalone process that the integration runner created for this run.
	pidFile := os.Getenv("TEST_REDIS_STANDALONE_PIDFILE")
	pid, err := os.ReadFile(pidFile)
	require.NoError(t, err, "standalone PID file from integration runner")
	info, err := common.String(cli.Do("INFO", "server"))
	require.NoError(t, err)
	require.Contains(t, info, "\r\nprocess_id:"+strings.TrimSpace(string(pid))+"\r\n")
	cfg := config.GetSyncerConfig()
	saved := *cfg
	t.Cleanup(func() { *cfg = saved })
	dir := t.TempDir()
	cfg.Cluster = nil
	cfg.Input = &config.InputConfig{Redis: node}
	cfg.Output = &config.OutputConfig{Redis: node}
	cfg.Channel = &config.ChannelConfig{Type: config.ChannelTypeStorer, Storer: &config.StorerConfig{DirPath: dir}, StaleCheckpointDuration: 24 * time.Hour}
	cfg.Server.MetricRoutePath = "/metrics"
	sc := NewSyncerCmd()
	sc.runWait = usync.NewWaitCloser(nil)
	t.Cleanup(func() { sc.runWait.Close(nil) })
	engine := gin.New()
	sc.httpHandler(engine)
	return &checkpointHTTPFixture{cli, sc, engine, dir, fmt.Sprintf("coverage:%d:", time.Now().UnixNano())}
}

func (f *checkpointHTTPFixture) post(t *testing.T, path string) {
	t.Helper()
	rec := httptest.NewRecorder()
	f.engine.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, path, nil))
	t.Logf("POST %s -> %d %s", path, rec.Code, rec.Body)
	require.Equal(t, http.StatusOK, rec.Code)
}

func (f *checkpointHTTPFixture) alias(t *testing.T, run string) string {
	t.Helper()
	old, _, err := checkpoint.GetCheckpointHash(f.cli, []string{run})
	require.NoError(t, err)
	name := f.prefix + "checkpoint:" + run
	t.Cleanup(func() {
		if old != "" {
			require.NoError(t, checkpoint.SetCheckpointHash(f.cli, run, old))
		} else {
			require.NoError(t, checkpoint.DelCheckpointHash(f.cli, run))
		}
	})
	require.NoError(t, checkpoint.SetCheckpointHash(f.cli, run, name))
	return name
}

func (f *checkpointHTTPFixture) ownKey(t *testing.T, db uint32, key string) {
	t.Helper()
	require.NoError(t, redis.SelectDB(f.cli, db))
	t.Cleanup(func() {
		require.NoError(t, redis.SelectDB(f.cli, db))
		_, err := f.cli.Do("DEL", key)
		require.NoError(t, err)
	})
}

func (f *checkpointHTTPFixture) seed(t *testing.T, db uint32, name, run string, offset int64, stamp time.Time) {
	t.Helper()
	f.ownKey(t, db, name)
	cp := checkpoint.CheckpointInfo{Key: name, RunId: run, Offset: offset, Version: "1"}
	require.NoError(t, checkpoint.SetCheckpoint(f.cli, &cp))
	require.NoError(t, redis.HSet(f.cli, name, cp.MTimeKey(), stamp.UnixNano()))
}

func (f *checkpointHTTPFixture) business(t *testing.T, suffix, value string) string {
	t.Helper()
	key := f.prefix + suffix
	f.ownKey(t, 0, key)
	_, err := f.cli.Do("SET", key, value)
	require.NoError(t, err)
	return key
}

func (f *checkpointHTTPFixture) checkValue(t *testing.T, key, want string) {
	t.Helper()
	require.NoError(t, redis.SelectDB(f.cli, 0))
	got, err := common.String(f.cli.Do("GET", key))
	require.NoError(t, err)
	require.Equal(t, want, got, key)
	t.Logf("GET %s -> %q", key, got)
}

func (f *checkpointHTTPFixture) checkAlias(t *testing.T, run, want string) {
	t.Helper()
	got, _, err := checkpoint.GetCheckpointHash(f.cli, []string{run})
	require.NoError(t, err)
	require.Equal(t, want, got, run)
	t.Logf("alias %s -> %q", run, got)
}

func (f *checkpointHTTPFixture) checkRecovery(t *testing.T, name, run, wantRun string, offset int64, db int) {
	t.Helper()
	cp, actualDB, err := checkpoint.GetCheckpoint(f.cli, name, []string{run})
	require.NoError(t, err)
	t.Logf("checkpoint %s -> %s/%d DB%d", name, cp.RunId, cp.Offset, actualDB)
	require.Equal(t, wantRun, cp.RunId)
	require.Equal(t, offset, cp.Offset)
	require.Equal(t, db, actualDB)
}

func (f *checkpointHTTPFixture) fields(t *testing.T, db uint32, name string) map[string]string {
	t.Helper()
	require.NoError(t, redis.SelectDB(f.cli, db))
	fields, err := common.StringMap(f.cli.Do("HGETALL", name))
	require.NoError(t, err)
	t.Logf("DB%d HGETALL %s -> %v", db, name, fields)
	return fields
}

func TestHTTPStorageGCProtectsRecoveryPoint(t *testing.T) {
	t.Run("alias_rebound_or_root_published_in_new_DB", func(t *testing.T) {
		f := newCheckpointHTTPFixture(t)
		run := f.prefix + "inactive"
		name := f.alias(t, run)
		f.seed(t, 0, name, run, 53, time.Now().Add(-48*time.Hour))
		total, removed, err := checkpoint.DelStaleCheckpoint(f.cli, name, run, 24*time.Hour, false)
		require.NoError(t, err)
		require.Equal(t, 1, total)
		require.Equal(t, 1, removed)

		// A publisher used a previously empty DB after the scan.
		f.seed(t, 3, name, run, 0, time.Now())
		deleted, err := checkpoint.DelEmptyCheckpointHash(f.cli, run, name)
		require.NoError(t, err)
		require.False(t, deleted)
		f.post(t, "/storage/gc")
		f.checkAlias(t, run, name)
		f.checkRecovery(t, name, run, run, 0, 3)

		require.NoError(t, checkpoint.DelCheckpoint(f.cli, name, run))
		require.NoError(t, checkpoint.SetCheckpointHash(f.cli, run, name+"-new"))
		deleted, err = checkpoint.DelEmptyCheckpointHash(f.cli, run, name)
		require.NoError(t, err)
		require.False(t, deleted)
		f.checkAlias(t, run, name+"-new")
		deleted, err = checkpoint.DelEmptyCheckpointHash(f.cli, run, name+"-new")
		require.NoError(t, err)
		require.True(t, deleted)
	})

	t.Run("standalone_active_fresh_and_stale", func(t *testing.T) {
		f := newCheckpointHTTPFixture(t)
		active, previous, err := redis.GetRunIds(f.cli)
		require.NoError(t, err)
		require.NotEmpty(t, active)
		now := time.Now()
		old := now.Add(-48 * time.Hour)
		fresh, stale := f.prefix+"fresh", f.prefix+"stale"
		activeCP, freshCP, staleCP := f.alias(t, active), f.alias(t, fresh), f.alias(t, stale)
		f.seed(t, 0, activeCP, active, 200, old)
		f.seed(t, 2, activeCP, active, 100, old)
		require.NoError(t, redis.HSet(f.cli, activeCP, "foreign", "keep"))
		f.seed(t, 0, freshCP, fresh, 300, now)
		f.seed(t, 0, staleCP, stale, 400, old)
		key := f.business(t, "business", "target-only")
		for run, stamp := range map[string]time.Time{active: old, fresh: now, stale: old} {
			dir := filepath.Join(f.dir, run)
			require.NoError(t, os.Mkdir(dir, 0700))
			file := filepath.Join(dir, "data")
			require.NoError(t, os.WriteFile(file, []byte("AOF"), 0600))
			require.NoError(t, os.Chtimes(file, stamp, stamp))
			t.Logf("run=%s file mtime=%s", run, stamp)
		}
		t.Logf("source IDs %s / %s", active, previous)
		for pass := 1; pass <= 2; pass++ {
			f.post(t, "/storage/gc")
			f.checkAlias(t, active, activeCP)
			f.checkAlias(t, fresh, freshCP)
			f.checkAlias(t, stale, "")
			f.checkRecovery(t, activeCP, active, active, 200, 0)
			f.checkRecovery(t, freshCP, fresh, fresh, 300, 0)
			require.Equal(t, "200", f.fields(t, 0, activeCP)[active+checkpoint.CheckpointOffsetSuffix])
			require.Equal(t, map[string]string{"foreign": "keep"}, f.fields(t, 2, activeCP))
			require.Empty(t, f.fields(t, 0, staleCP))
			entries, err := os.ReadDir(f.dir)
			require.NoError(t, err)
			var names []string
			for _, entry := range entries {
				names = append(names, entry.Name())
			}
			t.Logf("GC pass %d directories=%v", pass, names)
			require.ElementsMatch(t, []string{active, fresh}, names)
			f.checkValue(t, key, "target-only")
		}
	})
}
