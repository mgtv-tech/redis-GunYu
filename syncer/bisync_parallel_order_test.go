package syncer

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/checkpoint"
	redisclient "github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	rediscommon "github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	usync "github.com/mgtv-tech/redis-GunYu/pkg/sync"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

type parallelOrderTarget struct {
	*fakeNamespaceRedis
	frontierKey string
	mu          sync.Mutex
	lists       map[string][]string
	writes      [][2]int64
}

func (target *parallelOrderTarget) Do(cmd string, args ...interface{}) (interface{}, error) {
	reply, err := target.fakeNamespaceRedis.Do(cmd, args...)
	if err == nil && cmd == "hset" && fakeNamespaceStringArg(args[0]) == target.frontierKey {
		frontier, err := checkpoint.LoadBisyncFrontierSnapshot(target.fakeNamespaceRedis, target.frontierKey, []string{"r1"})
		if err != nil || frontier == nil {
			return nil, fmt.Errorf("read back written frontier: snapshot=%v err=%v", frontier, err)
		}
		target.mu.Lock()
		target.writes = append(target.writes, [2]int64{frontier.UnitSeq, frontier.Offset})
		target.mu.Unlock()
	}
	return reply, err
}

type parallelOrderWorker struct {
	*fakeBisyncPipelineRedis
	target  *parallelOrderTarget
	wait    usync.WaitCloser
	release <-chan struct{}
}

func (worker *parallelOrderWorker) NewTxnBatcher() rediscommon.CmdBatcher {
	return &parallelOrderBatch{CmdBatcher: worker.fakeBisyncPipelineRedis.NewTxnBatcher(), worker: worker}
}

type parallelOrderBatch struct {
	rediscommon.CmdBatcher
	worker *parallelOrderWorker
	key    string
	value  string
}

func (batch *parallelOrderBatch) WatchHashField(w rediscommon.HashFieldWatch) error {
	return w.Bind(batch.CmdBatcher)
}

func (batch *parallelOrderBatch) Put(cmd string, args ...interface{}) error {
	if cmd == "rpush" {
		if len(args) != 2 || batch.key != "" {
			return fmt.Errorf("unexpected RPUSH arguments: %q", args)
		}
		batch.key = string(args[0].([]byte))
		batch.value = string(args[1].([]byte))
	}
	return batch.CmdBatcher.Put(cmd, args...)
}

func (batch *parallelOrderBatch) Receive() ([]interface{}, error) {
	if batch.key == "" {
		return nil, fmt.Errorf("missing business RPUSH")
	}
	if batch.value == "second" {
		select {
		case <-batch.worker.release:
		case <-batch.worker.wait.Done():
			return nil, batch.worker.wait.Context().Err()
		}
	}
	target := batch.worker.target
	target.mu.Lock()
	target.lists[batch.key] = append(target.lists[batch.key], batch.value)
	target.mu.Unlock()
	return batch.CmdBatcher.Receive()
}

func TestBisyncParallelPreservesKeyOrderAndContinuousFrontier(t *testing.T) {
	const checkpointName = "redis-gunyu-checkpoint-bisync:parallel-order"
	target := &parallelOrderTarget{
		fakeNamespaceRedis: newFakeNamespaceRedis(),
		frontierKey:        checkpoint.BisyncFrontierKey(checkpointName),
		lists:              make(map[string][]string),
	}
	ro := NewRedisOutput(RedisOutputConfig{
		InputName:      t.Name(),
		CheckpointName: checkpointName,
		BatchCmdCount:  4,
		Parallelism:    2,
		ReplayMode:     config.ReplayModeParallel,
		Redis:          config.RedisConfig{Type: config.RedisTypeCluster, ClusterOptions: &config.RedisClusterOptions{}},
	})
	ro.bisyncOffset.Store(500)
	ackOffsetGauge.Set(0, t.Name())

	wait := usync.NewWaitCloser(nil)
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	factory := &fakeBisyncPipelineRedisFactory{}
	connections := 0
	ro.newRedisConn = func(context.Context) (redisclient.Redis, error) {
		connections++
		if connections == 1 {
			return target, nil
		}
		return &parallelOrderWorker{
			fakeBisyncPipelineRedis: factory.newRedis(config.RedisTypeCluster),
			target:                  target, wait: wait, release: release,
		}, nil
	}

	const keyA, keyB = "{a}:list", "{d}:list"
	units := make(chan *bisyncReplayUnit, 4)
	var replayUnits []*bisyncReplayUnit
	for i, cmd := range [][2]string{{keyA, "first"}, {keyA, "second"}, {keyB, "other-first"}, {keyB, "other-second"}} {
		start := 500 + int64(i)*10
		unit, err := buildBisyncReplayUnit(int64(i+1), start, start+10, false, []bisyncAofCommand{
			{Cmd: "rpush", Args: [][]byte{[]byte(cmd[0]), []byte(cmd[1])}},
		})
		require.NoError(t, err)
		replayUnits = append(replayUnits, unit)
	}
	require.Equal(t, replayUnits[0].Slot, replayUnits[1].Slot)
	require.Equal(t, replayUnits[2].Slot, replayUnits[3].Slot)
	require.NotEqual(t, replayUnits[0].Slot%2, replayUnits[2].Slot%2, "fixture requires different replay lanes")
	units <- replayUnits[0]
	units <- replayUnits[1]

	done := make(chan struct{})
	var replayErr error
	go func() {
		defer close(done)
		replayErr = ro.sendBisyncParallel(wait, "r1", units)
	}()
	t.Cleanup(func() {
		wait.Close(context.Canceled)
		unblock()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("parallel replay did not exit during cleanup")
		}
	})

	require.Eventually(t, func() bool {
		target.mu.Lock()
		defer target.mu.Unlock()
		return len(target.writes) != 0
	}, 3*time.Second, 10*time.Millisecond, "first frontier should be durable")
	units <- replayUnits[2]
	units <- replayUnits[3]
	close(units)

	// The coordinator publishes ACK 540 only after handling sequence 4.
	// By then it has also processed sequence 3 from the same lane.
	require.Eventually(t, func() bool {
		families, err := prometheus.DefaultGatherer.Gather()
		if err != nil {
			return false
		}
		for _, family := range families {
			if family.GetName() != config.AppName+"_output_ack_offset" {
				continue
			}
			for _, sample := range family.GetMetric() {
				for _, label := range sample.GetLabel() {
					if label.GetName() == "input" && label.GetValue() == t.Name() {
						return sample.GetGauge().GetValue() == 540
					}
				}
			}
		}
		return false
	}, 3*time.Second, 10*time.Millisecond, "other lane should commit while sequence 2 is blocked")

	target.mu.Lock()
	firstWrites := append([][2]int64(nil), target.writes...)
	valueA := append([]string(nil), target.lists[keyA]...)
	valueB := append([]string(nil), target.lists[keyB]...)
	target.mu.Unlock()
	require.Equal(t, [][2]int64{{1, 510}}, firstWrites, "durable frontier while sequence 2 is missing")
	require.EqualValues(t, 1, ro.bisyncSeq.Load())
	require.EqualValues(t, 510, ro.bisyncOffset.Load())
	require.Equal(t, []string{"first"}, valueA)
	require.Equal(t, []string{"other-first", "other-second"}, valueB)

	unblock()
	select {
	case <-done:
		require.NoError(t, replayErr)
	case <-time.After(3 * time.Second):
		t.Fatal("parallel replay did not finish after gap closed")
	}
	require.Equal(t, []string{"first", "second"}, target.lists[keyA])
	require.Equal(t, []string{"other-first", "other-second"}, target.lists[keyB])
	require.Equal(t, [][2]int64{{1, 510}, {4, 540}}, target.writes)
	require.EqualValues(t, 4, ro.bisyncSeq.Load())
	require.EqualValues(t, 540, ro.bisyncOffset.Load())
	t.Log("sequence 2 blocked: A=[first], B=[other-first other-second], frontier=(1,510); after release: A=[first second], frontier=(4,540)")
}
