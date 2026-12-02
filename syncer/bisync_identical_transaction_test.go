package syncer

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"strconv"
	"sync"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/checkpoint"
	usync "github.com/mgtv-tech/redis-GunYu/pkg/sync"
	"github.com/stretchr/testify/require"
)

// Capture each native transaction as issued by a local client or by GunYu.
// Feeding these commands back into the reverse parser also checks the actual
// position of the mirror marker in the sender's transaction.
func captureBisyncTransactions(t *testing.T, s *miniredis.Miniredis) func() [][]string {
	t.Helper()
	var completed [][]string
	var mu sync.Mutex
	transactions := make(map[*server.Peer][][]string)
	s.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
		mu.Lock()
		defer mu.Unlock()
		if cmd == "MULTI" {
			transactions[p] = nil
		}
		if txn, open := transactions[p]; open {
			txn = append(txn, append([]string{cmd}, args...))
			if cmd == "EXEC" {
				completed = append(completed, txn...)
				delete(transactions, p)
			} else {
				transactions[p] = txn
			}
		}
		return false
	})
	return func() [][]string {
		t.Helper()
		mu.Lock()
		defer mu.Unlock()
		require.NotEmpty(t, completed, "missing completed MULTI/EXEC")
		stream := completed
		completed = nil
		return stream
	}
}

func TestBisyncMirrorDoesNotSuppressIdenticalLocalTransaction(t *testing.T) {
	for _, mode := range []config.ReplayMode{config.ReplayModeSync, config.ReplayModePipeline, config.ReplayModeParallel} {
		t.Run(string(mode), func(t *testing.T) {
			left, right := miniredis.RunT(t), miniredis.RunT(t)
			leftTxns, rightTxns := captureBisyncTransactions(t, left), captureBisyncTransactions(t, right)
			const counter, list, token = "counter:{orders}", "events:{orders}", "order\x00event"
			ctx := context.Background()
			output := func(target *miniredis.Miniredis, sourceID string) *RedisOutput {
				t.Helper()
				cfg := newReplyTestOutput().cfg
				cfg.Redis.Addresses = []string{target.Addr()}
				cfg.InputName, cfg.RunId = sourceID, sourceID
				cfg.CheckpointName = checkpoint.BisyncCheckpointKeyPrefix + ":" + sourceID
				cfg.BisyncEnabled, cfg.CanTransaction, cfg.ReplayMode = true, true, mode
				out := NewRedisOutput(cfg)
				require.NoError(t, out.setRdbCheckpoint(ctx, sourceID, 0, config.Version))
				return out
			}
			toRight, toLeft := output(right, "left"), output(left, "right")
			writeLocal := func(out *RedisOutput) {
				t.Helper()
				c, err := out.NewRedisConn(ctx)
				require.NoError(t, err)
				defer c.Close()
				tx := c.NewTxnBatcher()
				require.NoError(t, tx.Put("INCRBY", counter, "3"))
				require.NoError(t, tx.Put("RPUSH", list, token))
				_, err = tx.Exec()
				require.NoError(t, err)
			}
			replay := func(out *RedisOutput, stream [][]string, wantUnits int) {
				t.Helper()
				var wire bytes.Buffer
				for _, cmd := range stream {
					writeAofCommand(t, &wire, cmd...)
				}
				wait := usync.NewWaitCloser(nil)
				defer wait.Close(nil)
				units := make(chan *bisyncReplayUnit, len(stream))
				start := out.bisyncOffset.Load()
				end := start + int64(wire.Len())
				err := out.parseAofReplayUnits(wait, bufio.NewReader(&wire), start, units)
				require.ErrorIs(t, err, io.EOF)
				require.Len(t, units, wantUnits, "captured transactions: %v", stream)
				switch mode {
				case config.ReplayModeSync:
					err = out.sendBisyncSync(wait, out.cfg.RunId, units)
				case config.ReplayModePipeline:
					err = out.sendBisyncPipeline(wait, out.cfg.RunId, units)
				case config.ReplayModeParallel:
					err = out.sendBisyncParallel(wait, out.cfg.RunId, units)
				}
				require.NoError(t, err)
				require.EqualValues(t, 1, out.bisyncSeq.Load())
				if wantUnits == 1 {
					require.Equal(t, end, out.bisyncOffset.Load())
				}
			}

			writeLocal(toLeft)
			replay(toRight, leftTxns(), 1)
			mirror := rightTxns()
			writeLocal(toRight)
			replay(toLeft, append(mirror, rightTxns()...), 1)
			replay(toRight, leftTxns(), 0)

			for side, incoming := range map[*miniredis.Miniredis]*RedisOutput{left: toLeft, right: toRight} {
				got, err := side.Get(counter)
				require.NoError(t, err)
				require.Equal(t, "6", got)
				events, err := side.List(list)
				require.NoError(t, err)
				require.Equal(t, []string{token, token}, events)
				key := checkpoint.BisyncFrontierKey(incoming.cfg.CheckpointName)
				if mode == config.ReplayModeSync {
					key = checkpoint.BisyncLatestCheckpointKey(incoming.cfg.CheckpointName, checkpoint.BisyncSlotTag(0))
				}
				require.Equal(t, "1", side.HGet(key, "unit_seq"))
				require.Equal(t, strconv.FormatInt(incoming.bisyncOffset.Load(), 10), side.HGet(key, "end_offset"))
			}
		})
	}
}
