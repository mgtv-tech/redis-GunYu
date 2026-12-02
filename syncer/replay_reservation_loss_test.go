package syncer

import (
	"context"
	"fmt"
	"testing"

	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/checkpoint"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	usync "github.com/mgtv-tech/redis-GunYu/pkg/sync"
	"github.com/stretchr/testify/require"
)

// Change the reservation after Redis has returned an actual successful reserve
// reply. Nothing in the wrapper changes transaction, confirmation or recovery.
type changeReservedField struct {
	client.Redis
	replace    bool
	key, field string
}

func (c *changeReservedField) Do(cmd string, args ...interface{}) (interface{}, error) {
	reply, err := c.Redis.Do(cmd, args...)
	if err != nil || cmd != "eval" || c.field != "" {
		return reply, err
	}
	field := 0
	switch args[0] {
	case reserveOrdinary:
		field = 3
	case reserveBisync:
		field = 4
	default:
		return reply, nil
	}
	if n, e := common.Int(reply, nil); e != nil || n != 1 {
		return nil, fmt.Errorf("unexpected reserve reply %v (%v)", reply, e)
	}
	c.key, c.field = args[2].(string), args[field].(string)
	if n, e := common.Int(c.Redis.Do("HDEL", c.key, c.field)); e != nil || n != 1 {
		return nil, fmt.Errorf("remove real reservation: HDEL=%d (%v)", n, e)
	}
	if c.replace {
		if _, err := c.Redis.Do("HSET", c.key, c.field, "other writer"); err != nil {
			return nil, err
		}
	}
	return reply, nil
}

func TestReplayReservationLoss(t *testing.T) {
	checkReplayReservationLoss(t, config.RedisConfig{Addresses: []string{confirmationRedis(t).Addr()}})
}

func checkReplayReservationLoss(t *testing.T, target config.RedisConfig) {
	for _, mode := range []string{"ordinary", "sync", "pipeline", "parallel"} {
		for _, fault := range []string{"deleted", "replaced"} {
			t.Run(mode+"/"+fault, func(t *testing.T) {
				name, err := checkpoint.NewBisyncCheckpointName()
				require.NoError(t, err)
				cfg := newReplyTestOutput().cfg
				cfg.Redis = target
				cfg.CanTransaction, cfg.EnableResumeFromBreakPoint = true, true
				cfg.BisyncEnabled = mode != "ordinary"
				cfg.ReplayMode = config.ReplayMode(mode)
				cfg.CheckpointName = name
				if !cfg.BisyncEnabled {
					cfg.CheckpointName = config.CheckpointKey + ":watch:" + name
				}
				out := NewRedisOutput(cfg)
				ctx := context.Background()
				c, err := out.NewRedisConn(ctx)
				require.NoError(t, err)
				t.Cleanup(func() { _ = c.Close() })
				run := "watch-" + name
				cp := checkpoint.CheckpointInfo{Key: cfg.CheckpointName, RunId: run, Version: config.Version, Offset: 1000}
				require.NoError(t, checkpoint.SetCheckpoint(c, &cp))
				counter := "counter:{" + checkpoint.BisyncSlotTag(9000) + "}:" + name
				_, err = c.Do("SET", counter, 0)
				require.NoError(t, err)
				op := bisyncAofCommand{Cmd: "incrby", Args: [][]byte{[]byte(counter), []byte("7")}}
				unit, err := buildBisyncReplayUnitWithMode(1, 1000, 1100, false, nil, []bisyncAofCommand{op}, out.bisyncSlotMode())
				require.NoError(t, err)
				injected := &changeReservedField{Redis: c, replace: fault == "replaced"}
				t.Cleanup(func() {
					for _, key := range []string{counter, cp.Key, injected.key, checkpoint.BisyncMarkerKey(name, unit.SlotTag), checkpoint.BisyncLatestCheckpointKey(name, unit.SlotTag), checkpoint.BisyncCommitRecordKey(name, unit.SlotTag, 1), checkpoint.BisyncCommitIndexKey(name, unit.SlotTag), checkpoint.BisyncGCFrontierKey(name, unit.SlotTag)} {
						if key != "" {
							_, e := c.Do("DEL", key)
							require.NoError(t, e)
						}
					}
				})
				apply := func(o *RedisOutput, target client.Redis, start int64) error {
					if cfg.BisyncEnabled {
						_, e := o.execBisyncUnit(target, run, unit, !cfg.ReplayMode.UsesFrontier())
						return e
					}
					_, e := confirmedOrdinaryBatch(target, cp, []cmdExecution{{Cmd: op.Cmd, Args: bisyncArgsToInterfaces(op.Args)}}, 0, start, 1100)
					return e
				}
				err = apply(out, injected, 1000)
				require.ErrorContains(t, err, "replay reservation changed")
				require.NotEmpty(t, injected.field)
				read := func(cmd string, args ...interface{}) string {
					v, e := common.String(c.Do(cmd, args...))
					require.NoError(t, e)
					return v
				}
				require.Equal(t, "0", read("GET", counter))
				require.Equal(t, "1000", read("HGET", cp.Key, cp.OffsetKey()))
				n, err := common.Int(c.Do("EXISTS", checkpoint.BisyncMarkerKey(name, unit.SlotTag)))
				require.NoError(t, err)
				require.Zero(t, n)
				if injected.replace {
					require.Equal(t, "other writer", read("HGET", injected.key, injected.field))
					_, err = NewRedisOutput(cfg).StartPoint(ctx, []string{run})
					require.ErrorContains(t, err, "unconfirmed replay")
					// Retire the simulated competing writer before testing recovery.
					n, err = common.Int(c.Do("HDEL", injected.key, injected.field))
					require.NoError(t, err)
					require.Equal(t, 1, n)
				}
				fresh := NewRedisOutput(cfg)
				start, err := fresh.StartPoint(ctx, []string{run})
				require.NoError(t, err)
				require.EqualValues(t, 1000, start.Offset)
				next, err := fresh.NewRedisConn(ctx)
				require.NoError(t, err)
				defer next.Close()
				require.NoError(t, apply(fresh, next, start.Offset))
				require.Equal(t, "7", read("GET", counter))
				confirmed, err := NewRedisOutput(cfg).StartPoint(ctx, []string{run})
				require.NoError(t, err)
				require.EqualValues(t, 1100, confirmed.Offset)
				t.Logf("counter after fault=0 root=1000 restart=%d final counter=7 fresh offset=%d", start.Offset, confirmed.Offset)
			})
		}
	}
}

func TestWatchedBatchExecutesOnce(t *testing.T) {
	c, err := client.NewRedis(config.RedisConfig{Addresses: []string{confirmationRedis(t).Addr()}})
	require.NoError(t, err)
	defer c.Close()
	checkWatchedBatchExecutesOnce(t, c)
}

func checkWatchedBatchExecutesOnce(t *testing.T, c client.Redis) {
	for _, first := range []string{"receive", "dispatch"} {
		t.Run(first, func(t *testing.T) {
			name, err := checkpoint.NewBisyncCheckpointName()
			require.NoError(t, err)
			key := name + ":{" + checkpoint.BisyncSlotTag(9000) + "}"
			counter := key + ":count"
			defer c.Do("DEL", key, counter)
			_, err = c.Do("HSET", key, "pending", "attempt")
			require.NoError(t, err)
			b := c.NewTxnBatcher()
			require.NoError(t, b.Put("incrby", counter, 7))
			require.NoError(t, (common.HashFieldWatch{Key: key, Field: "pending", Value: "attempt"}).Bind(b))
			if first == "receive" {
				r, e := b.Receive()
				require.NoError(t, e)
				require.NoError(t, common.CheckTxnRepliesError(r, 1))
			}
			require.NoError(t, b.Dispatch())
			require.NoError(t, b.Dispatch())
			r, e := b.Exec()
			require.NoError(t, e)
			require.NoError(t, common.CheckTxnRepliesError(r, 1))
			r, e = b.Receive()
			require.NoError(t, e)
			require.NoError(t, common.CheckTxnRepliesError(r, 1))
			got, e := common.String(c.Do("GET", counter))
			require.NoError(t, e)
			require.Equal(t, "7", got)
		})
	}
}

func TestReplayStopsAfterSameSlotRejection(t *testing.T) {
	checkReplayStopsAfterSameSlotRejection(t, config.RedisConfig{Addresses: []string{confirmationRedis(t).Addr()}})
}

func checkReplayStopsAfterSameSlotRejection(t *testing.T, target config.RedisConfig) {
	for _, mode := range []config.ReplayMode{config.ReplayModePipeline, config.ReplayModeParallel} {
		t.Run(string(mode), func(t *testing.T) {
			cfg := newReplyTestOutput().cfg
			name, err := checkpoint.NewBisyncCheckpointName()
			require.NoError(t, err)
			cfg.Redis, cfg.CheckpointName = target, name
			cfg.ReplayMode, cfg.BisyncEnabled, cfg.EnableResumeFromBreakPoint = mode, true, true
			cfg.BatchCmdCount, cfg.Parallelism = 4, 2
			out := NewRedisOutput(cfg)
			out.bisyncOffset.Store(1000)
			ctx := context.Background()
			c, err := out.NewRedisConn(ctx)
			require.NoError(t, err)
			defer c.Close()
			run := "guard-" + name
			cp := checkpoint.CheckpointInfo{Key: name, RunId: run, Version: config.Version, Offset: 1000}
			require.NoError(t, checkpoint.SetCheckpoint(c, &cp))
			key := "count:{" + checkpoint.BisyncSlotTag(9000) + "}:" + name
			_, err = c.Do("SET", key, "text")
			require.NoError(t, err)
			units := make(chan *bisyncReplayUnit, 2)
			for i, cmd := range []string{"incrby", "set"} {
				start := int64(1000 + 50*i)
				unit, err := buildBisyncReplayUnitWithMode(int64(i+1), start, start+50, false, nil, []bisyncAofCommand{{Cmd: cmd, Args: [][]byte{[]byte(key), []byte("9")}}}, out.bisyncSlotMode())
				require.NoError(t, err)
				defer c.Do("DEL", checkpoint.BisyncCommitRecordKey(name, unit.SlotTag, unit.Seq))
				defer c.Do("DEL", checkpoint.BisyncGCFrontierKey(name, unit.SlotTag))
				defer c.Do("DEL", checkpoint.BisyncMarkerKey(name, unit.SlotTag))
				defer c.Do("DEL", checkpoint.BisyncCommitIndexKey(name, unit.SlotTag))
				units <- unit
			}
			defer c.Do("DEL", key)
			defer c.Do("DEL", name)
			defer c.Do("DEL", checkpoint.BisyncFrontierKey(name))
			close(units)
			wait := usync.NewWaitCloser(nil)
			defer wait.Close(nil)
			if mode == config.ReplayModeParallel {
				err = out.sendBisyncParallel(wait, run, units)
			} else {
				err = out.sendBisyncPipeline(wait, run, units)
			}
			require.ErrorContains(t, err, "integer")
			got, err := common.String(c.Do("GET", key))
			require.NoError(t, err)
			require.Equal(t, "text", got)
			start, err := NewRedisOutput(cfg).StartPoint(ctx, []string{run})
			require.NoError(t, err)
			require.EqualValues(t, 1000, start.Offset)
		})
	}
}
