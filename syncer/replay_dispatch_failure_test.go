package syncer

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/mgtv-tech/redis-GunYu/config"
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
