package main

import (
	"errors"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/mgtv-tech/redis-GunYu/config"
	redisclient "github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	"github.com/mgtv-tech/redis-GunYu/tests/internal/workloadtest"
	"github.com/stretchr/testify/require"
)

// Reject a locally queued command once. Retried transactions use a fresh batch.
type workloadQueueFault struct {
	redisclient.Redis
	command string
	fault   error
	batches int
}
type workloadQueueBatch struct {
	common.CmdBatcher
	owner *workloadQueueFault
}

func (c *workloadQueueFault) NewTxnBatcher() common.CmdBatcher {
	c.batches++
	return &workloadQueueBatch{c.Redis.NewTxnBatcher(), c}
}
func (b *workloadQueueBatch) Put(cmd string, args ...interface{}) error {
	if b.owner.command == cmd && b.owner.batches == 1 {
		return b.owner.fault
	}
	return b.CmdBatcher.Put(cmd, args...)
}
func TestWorkloadAccountsOnlyCommittedTransactions(t *testing.T) {
	for _, cmd := range []string{"set", "hincrby", "rpush"} {
		for _, retry := range []bool{false, true} {
			s := miniredis.RunT(t)
			c, e := redisclient.NewRedis(config.RedisConfig{Type: config.RedisTypeStandalone, Addresses: []string{s.Addr()}})
			require.NoError(t, e)
			w := &clusterWriter{stats: &sideRuntime{keys: map[string]struct{}{}, commands: map[string]int{}}}
			fault := errors.New("command rejected")
			if retry {
				fault = errors.New("connection reset by peer")
			}
			cli := &workloadQueueFault{Redis: c, command: cmd, fault: fault}
			w.cli = cli
			e = writeTxnSet(w, "orders", 7)
			w.close()
			stats := w.stats.snapshot()
			if !retry {
				require.ErrorIs(t, e, fault)
				require.Empty(t, s.Keys())
				require.Empty(t, stats.Commands)
				require.Zero(t, stats.TransientRetries)
				continue
			}
			require.NoError(t, e)
			require.Equal(t, 2, cli.batches)
			require.Equal(t, 1, stats.TransientRetries)
			require.Equal(t, 1, stats.Commands["exec"])
			require.Len(t, s.Keys(), 3)
			for _, k := range s.Keys() {
				if s.Type(k) == "hash" {
					require.Equal(t, "1", s.HGet(k, "counter"))
				}
			}
		}
	}
}
func TestWorkloadRateAndPayloadAccounting(t *testing.T) {
	require.EqualValues(t, 7, estimatePayloadBytes("ab", []byte{0, 1, 2}, 17))
	require.Equal(t, "xxx", buildPayload(3, ""))
	require.Empty(t, buildPayload(0, "abc"))
	require.False(t, isTransientWriteError(nil))
	require.Equal(t, time.Second, writeRetryDelay(writeMaxAttempts))
	now := time.Now()
	throttleToTargetQPS(now, 1, 500)
	require.GreaterOrEqual(t, time.Since(now), 2*time.Millisecond)
}

func TestLostCommittedExecIsNotRetried(t *testing.T) {
	workloadtest.CheckLostExecReply(t, func(c redisclient.Redis) (error, int, int) {
		w := &clusterWriter{cli: c, stats: &sideRuntime{keys: map[string]struct{}{}, commands: map[string]int{}}}
		err := writeTxnSet(w, "orders", 7)
		return err, w.stats.commandCount(), w.stats.snapshot().TransientRetries
	})
}
