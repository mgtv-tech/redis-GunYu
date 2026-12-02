package cmd

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/gin-gonic/gin"
	"github.com/mgtv-tech/redis-GunYu/config"
	pb "github.com/mgtv-tech/redis-GunYu/pkg/api/golang"
	"github.com/mgtv-tech/redis-GunYu/pkg/cluster"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/checkpoint"
	usync "github.com/mgtv-tech/redis-GunYu/pkg/sync"
	"github.com/mgtv-tech/redis-GunYu/syncer"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type controlInput struct {
	syncer.Syncer
	run            string
	leader, paused bool
	resumed        int
	replicaErr     error
}

func (s *controlInput) State() syncer.SyncerState {
	if s.paused {
		return syncer.SyncerStatePause
	}
	return syncer.SyncerStateRun
}
func (s *controlInput) Role() syncer.SyncerRole {
	if s.leader {
		return syncer.SyncerRoleLeader
	}
	return syncer.SyncerRoleFollower
}
func (s *controlInput) IsLeader() bool                       { return s.leader }
func (s *controlInput) Pause()                               { s.paused = true }
func (s *controlInput) Resume()                              { s.paused = false; s.resumed++ }
func (s *controlInput) DelRunId()                            {}
func (s *controlInput) RunIds() []string                     { return []string{s.run} }
func (s *controlInput) ResetLocalHistory() ([]string, error) { return s.RunIds(), nil }
func (s *controlInput) ServiceReplica(*pb.SyncRequest, pb.ApiService_SyncServer) error {
	return s.replicaErr
}

func controlCommand(t *testing.T) *SyncerCmd {
	t.Helper()
	cfg := config.GetSyncerConfig()
	saved := *cfg
	t.Cleanup(func() { *cfg = saved })
	cfg.Server.MetricRoutePath = "/metrics"
	cfg.Cluster = nil
	sc := NewSyncerCmd()
	sc.runWait = usync.NewWaitCloserFromParent(sc.waitCloser, nil)
	t.Cleanup(func() { sc.Stop() })
	return sc
}
func controlRoute(t *testing.T, engine *gin.Engine, path string, want int) {
	t.Helper()
	rec := httptest.NewRecorder()
	engine.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, path, nil))
	require.Equal(t, want, rec.Code, "%s: %s", path, rec.Body)
}

func TestFullSyncRetriesOnlySelectedInputAfterCheckpointReadFailure(t *testing.T) {
	sc := controlCommand(t)
	left, right := miniredis.RunT(t), miniredis.RunT(t)
	first, second := standaloneTestRedis(left.Addr()), standaloneTestRedis(right.Addr())
	first.Addresses = append(first.Addresses, second.Address())
	first.SetClusterShards(append(first.GetClusterShards(), second.GetClusterShards()...))
	cfg := config.GetSyncerConfig()
	cfg.Input = &config.InputConfig{Redis: &first, SyncFrom: config.SelNodeStrategyMaster}
	cfg.Output = &config.OutputConfig{Redis: &first}
	a, b := &controlInput{run: "run-a"}, &controlInput{run: "run-b"}
	sc.syncers[left.Addr()] = syncerInfo{sync: a, wait: sc.runWait}
	sc.syncers[right.Addr()] = syncerInfo{sync: b, wait: sc.runWait}
	engine := gin.New()
	sc.httpHandler(engine)
	var rejected atomic.Bool
	rejected.Store(true)
	left.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
		if controlKeyspace(p, cmd, args...) {
			return true
		}
		if strings.EqualFold(cmd, "hgetall") && rejected.Load() {
			p.WriteError("ERR checkpoint read unavailable")
			return true
		}
		return false
	})
	for i, db := range []*miniredis.Miniredis{left, right} {
		run := []string{a.run, b.run}[i]
		db.HSet(config.CheckpointKeyHashKey, run, "checkpoint")
		db.HSet("checkpoint", run+checkpoint.CheckpointOffsetSuffix, "123")
		require.NoError(t, db.Set("balance", "17"))
	}
	for _, action := range []string{"pause", "resume", "handover", "fullsync"} {
		controlRoute(t, engine, "/syncer/"+action+"?inputs="+left.Addr()+",unknown", 400)
	}
	require.False(t, a.paused)
	require.Zero(t, a.resumed)
	controlRoute(t, engine, "/syncer/fullsync?inputs="+left.Addr(), 500)
	require.False(t, a.paused)
	require.Equal(t, 1, a.resumed)
	require.Equal(t, "123", left.HGet("checkpoint", a.run+checkpoint.CheckpointOffsetSuffix))
	rejected.Store(false)
	controlRoute(t, engine, "/syncer/fullsync?inputs="+left.Addr(), 200)
	require.False(t, a.paused)
	require.Equal(t, 2, a.resumed)
	require.Empty(t, left.HGet("checkpoint", a.run+checkpoint.CheckpointOffsetSuffix))
	require.False(t, b.paused)
	require.Zero(t, b.resumed)
	require.Equal(t, "123", right.HGet("checkpoint", b.run+checkpoint.CheckpointOffsetSuffix))
	for _, db := range []*miniredis.Miniredis{left, right} {
		v, err := db.Get("balance")
		require.NoError(t, err)
		require.Equal(t, "17", v)
	}
}

func TestStorageGCWaitsForSourceIdentity(t *testing.T) {
	sc := controlCommand(t)
	source, target := miniredis.RunT(t), miniredis.RunT(t)
	var available atomic.Bool
	source.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
		if !strings.EqualFold(cmd, "info") {
			return false
		}
		if available.Load() {
			p.WriteBulk("role:master\r\nmaster_replid:active\r\nmaster_replid2:previous\r\n")
		} else {
			p.WriteError("ERR replication unavailable")
		}
		return true
	})
	target.Server().SetPreHook(controlKeyspace)
	in, out := standaloneTestRedis(source.Addr()), standaloneTestRedis(target.Addr())
	dir := t.TempDir()
	cfg := config.GetSyncerConfig()
	cfg.Input = &config.InputConfig{Redis: &in}
	cfg.Output = &config.OutputConfig{Redis: &out}
	cfg.Channel = &config.ChannelConfig{Type: config.ChannelTypeStorer, Storer: &config.StorerConfig{DirPath: dir}, StaleCheckpointDuration: time.Hour}
	old := time.Now().Add(-24 * time.Hour)
	for _, run := range []string{"active", "previous", "obsolete"} {
		d := filepath.Join(dir, run)
		require.NoError(t, os.Mkdir(d, 0700))
		f := filepath.Join(d, "segment")
		require.NoError(t, os.WriteFile(f, []byte(run), 0600))
		require.NoError(t, os.Chtimes(f, old, old))
		target.HSet(config.CheckpointKeyHashKey, run, "cp-"+run)
		target.HSet("cp-"+run, run+checkpoint.CheckpointOffsetSuffix, "42", run+checkpoint.CheckpointRunIdSuffix, run, run+checkpoint.CheckpointMtimeSuffix, strconv.FormatInt(old.UnixNano(), 10))
	}
	engine := gin.New()
	sc.httpHandler(engine)
	controlRoute(t, engine, "/storage/gc", 200)
	require.DirExists(t, filepath.Join(dir, "obsolete"))
	require.Equal(t, "cp-obsolete", target.HGet(config.CheckpointKeyHashKey, "obsolete"))
	available.Store(true)
	controlRoute(t, engine, "/storage/gc", 200)
	require.NoDirExists(t, filepath.Join(dir, "obsolete"))
	require.Empty(t, target.HGet(config.CheckpointKeyHashKey, "obsolete"))
	for _, run := range []string{"active", "previous"} {
		got, err := os.ReadFile(filepath.Join(dir, run, "segment"))
		require.NoError(t, err)
		require.Equal(t, run, string(got))
		require.Equal(t, "cp-"+run, target.HGet(config.CheckpointKeyHashKey, run))
	}
}

func TestReplicaFailureScope(t *testing.T) {
	for _, tc := range []struct {
		name          string
		cause         error
		local, global bool
	}{
		{"transport", errors.New("disconnected"), false, false}, {"role", syncer.ErrRole, true, false}, {"restart", syncer.ErrBreak, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sc := controlCommand(t)
			req := &pb.SyncRequest{Node: &pb.Node{Address: "source-a"}}
			require.Equal(t, codes.Unavailable, status.Code(sc.Sync(req, nil)))
			child := usync.NewWaitCloser(nil)
			defer child.Close(nil)
			sc.syncers["source-a"] = syncerInfo{sync: &controlInput{replicaErr: tc.cause}, wait: child}
			require.ErrorIs(t, sc.Sync(req, nil), tc.cause)
			require.Equal(t, tc.local, child.IsClosed())
			require.Equal(t, tc.global, sc.runWait.IsClosed())
		})
	}
}

func TestHandoverAndLeaseLossAreScopedToElectedInput(t *testing.T) {
	sc := controlCommand(t)
	config.GetSyncerConfig().Cluster = &config.ClusterConfig{LeaseRenewInterval: time.Millisecond}
	db := miniredis.RunT(t)
	in := standaloneTestRedis(db.Addr())
	config.GetSyncerConfig().Input = &config.InputConfig{Redis: &in}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	c, err := cluster.NewRedisCluster(ctx, in, 3)
	require.NoError(t, err)
	defer c.Close()
	a, b := c.NewElection(ctx, "election", "peer-a"), c.NewElection(ctx, "election", "peer-b")
	role, err := sc.clusterCampaign(ctx, a)
	require.NoError(t, err)
	require.Equal(t, cluster.RoleLeader, role)
	follower := usync.NewWaitCloserFromContext(ctx, nil)
	leader := usync.NewWaitCloserFromContext(ctx, nil)
	defer follower.Close(nil)
	defer leader.Close(nil)
	sc.syncers["input-a"] = syncerInfo{sync: &pausedElectedInput{controlInput{leader: true, paused: true}}, wait: leader}
	sc.syncers["input-b"] = syncerInfo{sync: &pausedElectedInput{controlInput{paused: true}}, wait: follower}
	engine := gin.New()
	sc.httpHandler(engine)
	controlRoute(t, engine, "/syncer/handover?inputs=input-b", 200)
	require.False(t, follower.IsClosed())
	controlRoute(t, engine, "/syncer/handover?inputs=input-a", 200)
	require.ErrorIs(t, leader.Error(), syncer.ErrLeaderHandover)
	require.False(t, follower.IsClosed())
	require.NoError(t, a.Resign(ctx))
	sc.clusterTicker(follower, cluster.RoleFollower, b, "input-a", "election")
	require.NoError(t, ctx.Err())
	require.NoError(t, follower.Error())
	winner, err := a.Leader(ctx)
	require.NoError(t, err)
	require.Equal(t, "peer-b", winner.Address)
	stale := usync.NewWaitCloserFromContext(ctx, nil)
	sc.clusterTicker(stale, cluster.RoleLeader, a, "input-a", "election")
	require.ErrorIs(t, stale.Error(), cluster.ErrNotLeader)
	require.ErrorIs(t, stale.Error(), syncer.ErrBreak)
	require.False(t, sc.runWait.IsClosed())
}

// The fixture owns one populated DB. Miniredis does not implement INFO keyspace.
func controlKeyspace(p *server.Peer, cmd string, args ...string) bool {
	if strings.EqualFold(cmd, "info") && len(args) == 1 && strings.EqualFold(args[0], "keyspace") {
		p.WriteBulk("# Keyspace\r\ndb0:keys=3,expires=0,avg_ttl=0\r\n")
		return true
	}
	return false
}

type controlPeers []string

func (c controlPeers) Discover(context.Context, string) ([]string, error) { return c, nil }
func (controlPeers) Register(context.Context, string, string) error       { panic("unexpected registration") }
func (controlPeers) NewElection(context.Context, string, string) cluster.Election {
	panic("unexpected election")
}
func (controlPeers) Close() error { return nil }

func TestTakeoverRetriesPeerBeforePausingInput(t *testing.T) {
	sc := controlCommand(t)
	cfg := config.GetSyncerConfig()
	cfg.Cluster = &config.ClusterConfig{GroupName: "handover"}
	d := miniredis.RunT(t)
	input := standaloneTestRedis(d.Addr())
	cfg.Input = &config.InputConfig{Redis: &input}
	cfg.Output = &config.OutputConfig{Redis: &input}
	selected := &controlInput{run: "a"}
	sc.syncers[input.Address()] = syncerInfo{sync: selected, wait: sc.runWait}
	other := &controlInput{run: "other"}
	sc.syncers["other"] = syncerInfo{sync: other, wait: sc.runWait}
	var reject atomic.Bool
	reject.Store(true)
	seen := make(chan string, 4)
	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen <- r.Method + " " + r.URL.Path + " " + r.URL.Query().Get("inputs")
		if reject.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		// Publish the result under the same lock used by the takeover check.
		sc.mutex.Lock()
		selected.leader = true
		sc.mutex.Unlock()
		// The former owner can already have unregistered its worker.
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer peer.Close()
	sc.clusterCli = controlPeers{cfg.Server.ListenPeer, strings.TrimPrefix(peer.URL, "http://")}
	engine := gin.New()
	sc.httpHandler(engine)
	do := func(limit time.Duration, want int) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), limit)
		defer cancel()
		req := httptest.NewRequest(http.MethodPost, "/syncer/fullsync?inputs="+input.Address()+","+input.Address(), nil).WithContext(ctx)
		rec := httptest.NewRecorder()
		engine.ServeHTTP(rec, req)
		require.Equal(t, want, rec.Code)
		select {
		case path := <-seen:
			require.Equal(t, "POST /syncer/handover "+input.Address(), path)
		default:
			t.Fatal("peer did not receive handover")
		}
	}
	do(500*time.Millisecond, 500)
	require.Zero(t, selected.resumed)
	require.False(t, selected.paused)
	reject.Store(false)
	do(4*time.Second, 200)
	require.True(t, selected.leader)
	require.Equal(t, 1, selected.resumed)
	require.False(t, selected.paused)
	require.Zero(t, other.resumed)
	require.False(t, other.paused)
	require.Empty(t, seen)
}

func TestTakeoverWaitsForEveryRequestedInput(t *testing.T) {
	sc := controlCommand(t)
	// The local input won its election but initialPaused kept its stream unopened.
	sc.syncers["owned"] = syncerInfo{sync: &pausedElectedInput{controlInput{leader: true, paused: true}}, wait: sc.runWait}
	sc.syncers["unrelated"] = syncerInfo{sync: &controlInput{}, wait: sc.runWait}
	var requests []string
	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sc.mutex.Lock()
		defer sc.mutex.Unlock()
		requests = append(requests, r.URL.Query().Get("inputs"))
		sc.syncers["first"] = syncerInfo{sync: &controlInput{leader: true}, wait: sc.runWait}
		if len(requests) == 1 {
			// "second" is still unregistered during its election.
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		sc.syncers["second"] = syncerInfo{sync: &controlInput{leader: true}, wait: sc.runWait}
	}))
	defer peer.Close()
	sc.clusterCli = controlPeers{strings.TrimPrefix(peer.URL, "http://")}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	require.NoError(t, sc.takeover(ctx, []string{"owned", "first", "second"}))
	sc.mutex.RLock()
	defer sc.mutex.RUnlock()
	require.Equal(t, []string{"first,second", "second"}, requests)
}

// An initially paused worker has an election role before a replica leader exists.
type pausedElectedInput struct{ controlInput }

func (*pausedElectedInput) IsLeader() bool { return false }

func TestTakeoverWithoutPeersRequiresLocalLeadership(t *testing.T) {
	sc := controlCommand(t)
	sc.clusterCli = controlPeers{config.GetSyncerConfig().Server.ListenPeer}
	paused := &pausedElectedInput{controlInput{leader: true, paused: true}}
	sc.syncers["paused"] = syncerInfo{sync: paused, wait: sc.runWait}
	sc.syncers["follower"] = syncerInfo{sync: &controlInput{}, wait: sc.runWait}
	require.NoError(t, sc.takeover(context.Background(), []string{"paused"}))
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, sc.takeover(ctx, []string{"paused", "follower"}), context.DeadlineExceeded)
	require.True(t, paused.paused)
}

func TestFullSyncFlushesOnlyMappedOutputAfterRetry(t *testing.T) {
	sc := controlCommand(t)
	selected, other := miniredis.RunT(t), miniredis.RunT(t)
	for _, db := range []*miniredis.Miniredis{selected, other} {
		require.NoError(t, db.Set("balance", "17"))
	}
	paired := func(a, b string) config.RedisConfig {
		cfg, peer := standaloneTestRedis(a), standaloneTestRedis(b)
		cfg.Addresses = append(cfg.Addresses, b)
		cfg.SetClusterShards(append(cfg.GetClusterShards(), peer.GetClusterShards()...))
		return cfg
	}
	in, out := paired("input-a", "input-b"), paired(selected.Addr(), other.Addr())
	cfg := config.GetSyncerConfig()
	cfg.Input = &config.InputConfig{Redis: &in, SyncFrom: config.SelNodeStrategyMaster}
	cfg.Output = &config.OutputConfig{Redis: &out}
	a, b := &controlInput{run: "a"}, &controlInput{run: "b"}
	sc.syncers["input-a"] = syncerInfo{sync: a, wait: sc.runWait}
	sc.syncers["input-b"] = syncerInfo{sync: b, wait: sc.runWait}
	engine := gin.New()
	sc.httpHandler(engine)
	// The request deadline stops retries when this output rejects the operator's
	// configured command. Verify recovery using the public resume and fullsync routes.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	selected.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
		if strings.EqualFold(cmd, "unavailable-flush") {
			p.WriteError("ERR unavailable")
			cancel()
			return true
		}
		return false
	})
	path := "/syncer/fullsync?inputs=input-a&flushdb=yes"
	rec := httptest.NewRecorder()
	engine.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, path+"&flushCommand=unavailable-flush", nil).WithContext(ctx))
	require.Equal(t, 500, rec.Code)
	controlRoute(t, engine, "/syncer/resume?inputs=input-a", 200)
	require.False(t, a.paused)
	for _, db := range []*miniredis.Miniredis{selected, other} {
		value, err := db.Get("balance")
		require.NoError(t, err)
		require.Equal(t, "17", value)
	}
	controlRoute(t, engine, path, 200)
	require.False(t, selected.Exists("balance"))
	require.False(t, a.paused)
	value, err := other.Get("balance")
	require.NoError(t, err)
	require.Equal(t, "17", value)
	require.Zero(t, b.resumed)
	require.False(t, b.paused)
}

func TestPartialOutputSelectionUsesShardRanges(t *testing.T) {
	sc := controlCommand(t)
	cfg := config.GetSyncerConfig()
	makeCluster := func(first, second string, boundary int, reverse bool) *config.RedisConfig {
		a, b := clusterTestRedis(first), clusterTestRedis(second)
		shards := []*config.RedisClusterShard{a.GetClusterShards()[0], b.GetClusterShards()[0]}
		shards[0].Slots.Ranges[0].Right = boundary
		shards[1].Slots.Ranges[0].Left = boundary + 1
		if reverse {
			shards[0], shards[1] = shards[1], shards[0]
		}
		a.Addresses = []string{first, second}
		a.SetClusterShards(shards)
		return &a
	}
	cfg.Input = &config.InputConfig{Redis: makeCluster("in-a", "in-b", 8191, false), Mode: config.InputModeDynamic, SyncFrom: config.SelNodeStrategyMaster}
	cfg.Output = &config.OutputConfig{Redis: makeCluster("out-a", "out-b", 8191, true)}
	ctx := context.Background()
	for _, addr := range []string{"in-a", "in-b"} {
		outputs, err := sc.filterOutput(ctx, []string{addr})
		require.NoError(t, err)
		require.Len(t, outputs, 1)
		require.Equal(t, strings.Replace(addr, "in-", "out-", 1), outputs[0].Address())
	}
	outputs, err := sc.filterOutput(ctx, []string{"unknown"})
	require.ErrorContains(t, err, "no this redis")
	require.Empty(t, outputs)
	cfg.Output.Redis = makeCluster("out-a", "out-b", 7999, true)
	outputs, err = sc.filterOutput(ctx, []string{"in-a"})
	require.ErrorContains(t, err, "inconsistent")
	require.Empty(t, outputs)
	standalone := standaloneTestRedis("out")
	cfg.Output.Redis = &standalone
	outputs, err = sc.filterOutput(ctx, []string{"in-b"})
	require.ErrorContains(t, err, "different")
	require.Empty(t, outputs)
}

func TestHAStopsWhenSourceRoleChangesBeforeCampaign(t *testing.T) {
	sc := controlCommand(t)
	cfg := config.GetSyncerConfig()
	cfg.Cluster = &config.ClusterConfig{GroupName: "role", LeaseRenewInterval: time.Second}
	db := miniredis.RunT(t)
	in := standaloneTestRedis(db.Addr())
	c, err := cluster.NewRedisCluster(context.Background(), in, 3)
	require.NoError(t, err)
	defer c.Close()
	for _, tc := range []struct {
		name, role string
		cause      error
	}{{"demoted", "slave", syncer.ErrRedisTypologyChanged}, {"unavailable", "", syncer.ErrRestart}} {
		t.Run(tc.name, func(t *testing.T) {
			db.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
				if !strings.EqualFold(cmd, "info") {
					return false
				}
				if tc.role == "" {
					p.WriteError("ERR unavailable")
				} else {
					p.WriteBulk("role:" + tc.role + "\r\n")
				}
				return true
			})
			wait := usync.NewWaitCloser(nil)
			sc.runCluster(wait, c, []syncer.SyncerConfig{{Input: in}})
			select {
			case <-wait.Done():
			case <-time.After(2 * time.Second):
				wait.Close(context.DeadlineExceeded)
				t.Fatal("role check did not stop election")
			}
			wait.WgWait()
			require.ErrorIs(t, wait.Error(), tc.cause)
			require.Empty(t, db.Keys())
			require.Nil(t, sc.getSyncer(db.Addr()).sync)
		})
	}
}

func TestControlRoutesResolveReplicaAddressToRunningInput(t *testing.T) {
	sc := controlCommand(t)
	cfg := config.GetSyncerConfig()
	in := clusterTestRedis("master")
	shard := in.GetClusterShards()[0]
	shard.Slaves = []config.RedisNode{{Address: "replica", Role: config.RedisRoleSlave, Health: "online"}}
	in.SetClusterShards([]*config.RedisClusterShard{shard})
	cfg.Input = &config.InputConfig{Redis: &in, SyncFrom: config.SelNodeStrategyMaster, Mode: config.InputModeDynamic}
	worker := &controlInput{}
	sc.syncers["master"] = syncerInfo{sync: worker, wait: sc.runWait}
	engine := gin.New()
	sc.httpHandler(engine)
	controlRoute(t, engine, "/syncer/pause?inputs=replica", 200)
	require.True(t, worker.paused)
	controlRoute(t, engine, "/syncer/resume?inputs=all", 200)
	require.False(t, worker.paused)
	require.Equal(t, 1, worker.resumed)
	sc.delSyncer("master")
	controlRoute(t, engine, "/syncer/pause?inputs=replica", 400)
	require.False(t, worker.paused)
}

func TestTopologyWatcherRestartsOnChangedShardCount(t *testing.T) {
	sc := controlCommand(t)
	cfg := config.GetSyncerConfig()
	db := miniredis.RunT(t)
	in := clusterTestRedis(db.Addr())
	active := in.GetClusterShards()[0].Clone()
	// The snapshot had two shards. The next probe reports only the active shard.
	old := active.Clone()
	old.Master.Address = "old-master"
	old.Slots.Ranges = []config.RedisSlotRange{{Left: 0, Right: 7}}
	in.SetClusterShards([]*config.RedisClusterShard{active, old})
	db.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
		if strings.EqualFold(cmd, "cluster") && len(args) == 1 && strings.EqualFold(args[0], "nodes") {
			p.WriteBulk("id " + db.Addr() + "@18000 myself,master - 0 0 1 connected 0-16383\n")
			return true
		}
		return false
	})
	cfg.Input = &config.InputConfig{Redis: &in, Mode: config.InputModeDynamic, SyncFrom: config.SelNodeStrategyMaster}
	out := standaloneTestRedis(db.Addr())
	enabled := false
	cfg.Output = &config.OutputConfig{Redis: &out, Replay: config.ReplayConfig{ReplayTransaction: &enabled}}
	cfg.Server.CheckRedisTypologyTicker = 5 * time.Millisecond
	sc.checkTypology(sc.runWait, true, false, false)
	select {
	case <-sc.runWait.Done():
		require.ErrorIs(t, sc.runWait.Error(), syncer.ErrRestart)
	case <-time.After(3 * time.Second):
		t.Fatal("missing topology restart")
	}
}

func TestRestartRoutesDegradeWhenSlotOwnershipNoLongerMatches(t *testing.T) {
	sc := controlCommand(t)
	cfg := config.GetSyncerConfig()
	a, b := clusterTestRedis("source-1"), clusterTestRedis("source-2")
	first, second := a.GetClusterShards()[0], b.GetClusterShards()[0]
	first.Slots.Ranges[0].Right = 7000
	second.Slots.Ranges[0].Left = 7001
	a.Addresses = []string{"source-1", "source-2"}
	a.SetClusterShards([]*config.RedisClusterShard{first, second})
	target := clusterTestRedis("out")
	cfg.Input = &config.InputConfig{Redis: &a, SyncFrom: config.SelNodeStrategyMaster, Mode: config.InputModeStatic}
	enabled := true
	cfg.Output = &config.OutputConfig{Redis: &target, Replay: config.ReplayConfig{ReplayTransaction: &enabled}}
	cfg.Channel = &config.ChannelConfig{Type: config.ChannelTypeMemory, Memory: &config.MemoryConfig{MaxSize: 2048}}
	for _, mode := range []config.InputMode{config.InputModeStatic, config.InputModeDynamic} {
		cfg.Input.Mode = mode
		routes, watchIn, watchOut, txn, err := sc.syncerConfigs()
		require.NoError(t, err)
		require.True(t, watchIn)
		require.True(t, watchOut)
		require.False(t, txn)
		require.Len(t, routes, 2)
		for _, route := range routes {
			require.False(t, route.CanTransaction)
			require.Equal(t, "out", route.Output.Address())
			require.Equal(t, config.RedisTypeStandalone, route.Input.Type)
			require.EqualValues(t, 1024, route.Channel.BackendMaxSize())
		}
	}
	one, two := standaloneTestRedis("out-1"), standaloneTestRedis("out-2")
	one.Addresses = append(one.Addresses, "out-2")
	one.SetClusterShards(append(one.GetClusterShards(), two.GetClusterShards()...))
	cfg.Output.Redis = &one
	routes, _, _, _, err := sc.syncerConfigs()
	require.ErrorIs(t, err, syncer.ErrQuit)
	require.Empty(t, routes)
}
