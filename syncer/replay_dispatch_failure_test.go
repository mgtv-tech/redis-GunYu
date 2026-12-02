package syncer

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/rdb"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/checkpoint"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	usync "github.com/mgtv-tech/redis-GunYu/pkg/sync"
	"github.com/stretchr/testify/require"
)

type rejectedUnitWorker struct {
	*fakeBisyncPipelineRedis
	stage string
}

func (w *rejectedUnitWorker) NewTxnBatcher() common.CmdBatcher {
	return &rejectedUnitBatch{CmdBatcher: w.fakeBisyncPipelineRedis.NewTxnBatcher(), stage: w.stage}
}

// Confirmation is a separate Redis operation after the native EXEC.
type rejectedConfirmation struct {
	client.Redis
	stage string
}

func (c rejectedConfirmation) Do(cmd string, args ...interface{}) (interface{}, error) {
	if cmd == "eval" && args[0] == finishReplay {
		if c.stage == "hset" || c.stage == "zadd" {
			return nil, errors.New("metadata refused " + c.stage)
		}
		return int64(1), nil
	}
	return c.Redis.Do(cmd, args...)
}

func (w *rejectedUnitWorker) Do(cmd string, args ...interface{}) (interface{}, error) {
	return rejectedConfirmation{w.fakeBisyncPipelineRedis, w.stage}.Do(cmd, args...)
}

type rejectedUnitBatch struct {
	common.CmdBatcher
	stage string
}

func (b *rejectedUnitBatch) WatchHashField(w common.HashFieldWatch) error {
	return w.Bind(b.CmdBatcher)
}

func (b *rejectedUnitBatch) Put(cmd string, args ...interface{}) error {
	if strings.EqualFold(cmd, b.stage) {
		return errors.New("queue refused " + cmd)
	}
	return b.CmdBatcher.Put(cmd, args...)
}
func (b *rejectedUnitBatch) Dispatch() error {
	if b.stage == "dispatch" {
		return errors.New("dispatch refused")
	}
	return b.CmdBatcher.Dispatch()
}
func (b *rejectedUnitBatch) Receive() ([]interface{}, error) {
	switch b.stage {
	case "receive":
		return nil, errors.New("reply missing")
	case "shape":
		return []interface{}{"OK"}, nil
	}
	return b.CmdBatcher.Receive()
}
func TestDispatchFailureLeavesDurableFrontierAtPreviousUnit(t *testing.T) {
	for _, mode := range []config.ReplayMode{config.ReplayModePipeline, config.ReplayModeParallel} {
		for _, stage := range []string{"coordinator", "connection", "set", "rpush", "hset", "zadd", "dispatch", "receive", "shape"} {
			t.Run(string(mode)+"/"+stage, func(t *testing.T) {
				ro := newReplyTestOutput()
				ro.cfg.ReplayMode = mode
				ro.cfg.CheckpointName = checkpoint.BisyncCheckpointKeyPrefix + ":scope"
				ro.cfg.BatchCmdCount = 0
				ro.cfg.Parallelism = 1
				ro.bisyncOffset.Store(400)
				db := newFakeNamespaceRedis()
				key := checkpoint.BisyncFrontierKey(ro.cfg.CheckpointName)
				require.NoError(t, checkpoint.SaveBisyncFrontierSnapshot(db, key, &checkpoint.BisyncFrontierSnapshot{RunID: "r", UnitSeq: 1, Offset: 400}))
				ro.bisyncSeq.Store(1)
				f := &fakeBisyncPipelineRedisFactory{}
				calls := 0
				ro.newRedisConn = func(context.Context) (client.Redis, error) {
					calls++
					if calls == 1 {
						if stage == "coordinator" {
							return nil, errors.New("coordinator unavailable")
						}
						return rejectedConfirmation{db, stage}, nil
					}
					if stage == "connection" {
						return nil, errors.New("worker unavailable")
					}
					return &rejectedUnitWorker{f.newRedis(config.RedisTypeStandalone), stage}, nil
				}
				unit, err := buildBisyncReplayUnit(2, 400, 432, false, []bisyncAofCommand{{Cmd: "rpush", Args: [][]byte{[]byte("q"), []byte("x")}}})
				require.NoError(t, err)
				units := make(chan *bisyncReplayUnit, 1)
				units <- unit
				close(units)
				wait := usync.NewWaitCloser(nil)
				defer wait.Close(nil)
				if mode == config.ReplayModePipeline {
					err = ro.sendBisyncPipeline(wait, "r", units)
				} else {
					err = ro.sendBisyncParallel(wait, "r", units)
				}
				require.Error(t, err)
				snap, err := checkpoint.LoadBisyncFrontierSnapshot(db, key, []string{"r"})
				require.NoError(t, err)
				require.EqualValues(t, 400, snap.Offset)
				require.EqualValues(t, 1, snap.UnitSeq)
			})
		}
	}
}

func TestBisyncSyncRetainsLastOffsetWhenTargetRefusesUnit(t *testing.T) {
	for stage, want := range map[string]string{
		"dial":    "dial refused",
		"batcher": "does not support transaction batcher",
		"set":     "queue refused set",
		"rpush":   "queue refused rpush",
		"receive": "reply missing",
		"shape":   "unexpected txn reply count",
	} {
		t.Run(stage, func(t *testing.T) {
			ro := newReplyTestOutput()
			ro.bisyncSeq.Store(1)
			ro.bisyncOffset.Store(400)
			f := &fakeBisyncPipelineRedisFactory{}
			ro.newRedisConn = func(context.Context) (client.Redis, error) {
				switch stage {
				case "dial":
					return nil, errors.New("dial refused")
				case "batcher":
					return &fakeReplyRedis{}, nil
				default:
					return &rejectedUnitWorker{fakeBisyncPipelineRedis: f.newRedis(config.RedisTypeStandalone), stage: stage}, nil
				}
			}
			unit, err := buildBisyncReplayUnit(2, 401, 430, false, []bisyncAofCommand{{Cmd: "rpush", Args: [][]byte{[]byte("orders"), []byte("order-2")}}})
			require.NoError(t, err)
			input := make(chan *bisyncReplayUnit, 1)
			input <- unit
			close(input)
			wait := usync.NewWaitCloser(nil)
			defer wait.Close(nil)
			err = ro.sendBisyncSync(wait, "r", input)
			require.ErrorContains(t, err, want)
			require.EqualValues(t, 1, ro.bisyncSeq.Load())
			require.EqualValues(t, 400, ro.bisyncOffset.Load())
		})
	}
}

func TestBisyncSnapshotStopsOnRejectedTransaction(t *testing.T) {
	for stage, want := range map[string]string{
		"dial":    "connection refused",
		"batcher": "does not support transaction batcher",
		"set":     "queue refused set",
		"rpush":   "queue refused rpush",
		"exec":    "exec rejected",
	} {
		t.Run(stage, func(t *testing.T) {
			ro := newReplyTestOutput()
			out := &fakeReplyRedis{}
			ro.newRedisConn = func(context.Context) (client.Redis, error) {
				if stage == "dial" {
					return nil, errors.New("connection refused")
				}
				if stage != "batcher" {
					out.batcher = &rejectedUnitBatch{CmdBatcher: &fakeReplyBatcher{execErr: errors.New("exec rejected")}, stage: stage}
				}
				return out, nil
			}
			input := make(chan *rdb.BinEntry, 1)
			input <- &rdb.BinEntry{Key: []byte("orders"), ObjectParser: &fakeRdbParser{firstBin: true, cmds: []fakeRdbExecCmd{{cmd: "rpush", args: []interface{}{"orders", "order-2"}}}}}
			close(input)
			err := ro.rdbReplayBisync(context.Background(), "r", 430, input)
			require.ErrorContains(t, err, want)
			require.EqualValues(t, -1, ro.bisyncOffset.Load())
		})
	}
}

func TestJournalCleanupRequiresCompleteIndexReplies(t *testing.T) {
	const index = "journal-index"
	refused := errors.New("index read refused")
	for _, tc := range []struct {
		name      string
		batch     common.CmdBatcher
		want      []string
		wantError bool
	}{
		{"queue_error", &rejectedUnitBatch{stage: "zrangebyscore"}, nil, true},
		{"read_error", &fakeReplyBatcher{execErr: refused}, nil, true},
		{"missing_reply", &fakeReplyBatcher{execReplies: []interface{}{}}, nil, true},
		{"wrong_type", &fakeReplyBatcher{execReplies: []interface{}{int64(3)}}, nil, true},
		{"absent_index", &fakeReplyBatcher{execReplies: []interface{}{nil}}, nil, false},
		{"committed", &fakeReplyBatcher{execReplies: []interface{}{[]interface{}{[]byte("commit-1")}}}, []string{"commit-1"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			keys, err := loadBisyncCommitRecordKeys(&fakeReplyRedis{batcher: tc.batch}, []string{index})
			if tc.wantError {
				require.Error(t, err)
				require.Nil(t, keys)
				return
			}
			require.NoError(t, err)
			require.ElementsMatch(t, tc.want, keys)
		})
	}
	keys, err := loadBisyncCommitRecordKeys(nil, nil)
	require.NoError(t, err)
	require.Empty(t, keys)
}

func TestBisyncRejectsUnroutableUnitBeforeDispatch(t *testing.T) {
	cmd := bisyncAofCommand{Cmd: "module.write", Args: [][]byte{[]byte("target")}}
	for _, tc := range []struct {
		name   string
		keys   []string
		found  bool
		err    error
		reason string
	}{
		{"metadata_error", nil, false, errors.New("node unavailable"), "node unavailable"},
		{"unknown_command", nil, false, nil, "not slot-routable"},
		{"no_keys", nil, true, nil, "no routed keys"},
		{"different_slots", []string{"{one}a", "{two}b"}, true, nil, "cross-slot"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resolver := func(string, [][]byte) ([]string, bool, error) { return tc.keys, tc.found, tc.err }
			unit, err := buildBisyncReplayUnitWithMode(1, 1, 10, true, resolver, []bisyncAofCommand{cmd}, bisyncSlotMode{})
			require.ErrorContains(t, err, tc.reason)
			require.Nil(t, unit)
		})
	}
	unit, err := buildBisyncReplayUnit(1, 1, 10, true, nil)
	require.ErrorContains(t, err, "empty replay unit")
	require.Nil(t, unit)
}

type cleanupFailureRedis struct {
	fakeReplyRedis
	attempted [][]interface{}
}

func (c *cleanupFailureRedis) Do(cmd string, args ...interface{}) (interface{}, error) {
	if cmd != "del" {
		return nil, errors.New("unexpected command " + cmd)
	}
	c.attempted = append(c.attempted, append([]interface{}(nil), args...))
	return nil, fmt.Errorf("cannot delete %s", args[0])
}

func TestDetachedJournalCleanupReportsEachFailedDeletion(t *testing.T) {
	c := &cleanupFailureRedis{}
	c.batcher = &fakeReplyBatcher{execReplies: []interface{}{[]interface{}{[]byte("commit-10")}}}
	s := newTestSyncerForCheckpointMigration()
	err := s.cleanupBisyncNamespace(c, "old", checkpoint.BisyncModePipeline, []uint16{0})
	require.ErrorContains(t, err, "cannot delete commit-10")
	require.ErrorContains(t, err, "cannot delete old")
	require.Len(t, c.attempted, 3)
	c.attempted = nil
	err = deleteBisyncKeysInChunks(c, []string{"", "old-a", "", "old-b", ""}, 0)
	require.ErrorContains(t, err, "old-a")
	require.ErrorContains(t, err, "old-b")
	require.Equal(t, [][]interface{}{{"old-a"}, {"old-b"}}, c.attempted)
	require.NoError(t, s.cleanupBisyncNamespace(nil, "", checkpoint.BisyncModePipeline, nil))
}

func TestSnapshotGlobalLaneRequiresAUsablePrimary(t *testing.T) {
	ro := newReplyTestOutput()
	targets, err := ro.bisyncRdbGlobalTargets(nil)
	require.NoError(t, err)
	require.Empty(t, targets)
	ro.cfg.Redis = newBisyncRdbTestClusterConfig()
	for _, tc := range []struct {
		name      string
		addresses []string
		want      string
	}{
		{"empty topology", nil, "no primary targets"},
		{"unassigned primary", []string{"unassigned"}, "missing slot metadata"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			targets, err := ro.bisyncRdbGlobalTargets(rdbDiscoveryNode{addresses: tc.addresses})
			require.ErrorContains(t, err, tc.want)
			require.Empty(t, targets)
		})
	}
	ro.cfg.Redis = newBisyncRdbTestClusterConfig("one", "two")
	shards := ro.cfg.Redis.GetClusterShards()
	shards[1].Slots.Ranges = nil
	ro.cfg.Redis.SetClusterShards(shards)
	targets, err = ro.bisyncRdbGlobalTargets(nil)
	require.ErrorContains(t, err, "no slot ranges")
	require.Empty(t, targets)
	err = ro.execBisyncRdbGlobalUnit("r", &bisyncReplayUnit{}, []bisyncRdbGlobalExecTarget{{bisyncRdbGlobalTarget: bisyncRdbGlobalTarget{Address: "gone"}}})
	require.ErrorContains(t, err, "nil redis connection")
}
