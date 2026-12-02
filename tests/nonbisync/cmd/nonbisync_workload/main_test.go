package main

import (
	"errors"
	"fmt"
	"net"
	"testing"

	redisclient "github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/stretchr/testify/require"
)

type workloadReply struct {
	value interface{}
	err   error
}

type workloadCall struct {
	command string
	args    []interface{}
}

type scriptedWorkloadRedis struct {
	redisclient.Redis
	replies []workloadReply
	calls   []workloadCall
}

func (cli *scriptedWorkloadRedis) Do(cmd string, args ...interface{}) (interface{}, error) {
	cli.calls = append(cli.calls, workloadCall{cmd, append([]interface{}(nil), args...)})
	if len(cli.replies) == 0 {
		return nil, fmt.Errorf("unexpected call %d: %s %v", len(cli.calls), cmd, args)
	}
	reply := cli.replies[0]
	cli.replies = cli.replies[1:]
	return reply.value, reply.err
}

func TestWorkloadCountsOnlyAcknowledgedWrites(t *testing.T) {
	wrongType := errors.New("WRONGTYPE")
	for _, tc := range []struct {
		name                            string
		replies                         []workloadReply
		err                             error
		successes, keys, bytes, retries int
	}{
		{"transient_then_success", []workloadReply{{err: errors.New("connection reset by peer")}, {value: "OK"}}, nil, 1, 1, 3, 1},
		{"permanent_failure", []workloadReply{{err: wrongType}}, wrongType, 0, 0, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cli := &scriptedWorkloadRedis{replies: tc.replies}
			stats := sideRuntime{commands: map[string]int{}, keys: map[string]struct{}{}}
			writer := clusterWriter{cli: cli, stats: &stats}
			err := writer.do("SET", "k", "xy")
			if tc.err == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, tc.err)
			}
			require.Len(t, cli.calls, len(tc.replies))
			require.Empty(t, cli.replies)
			for _, call := range cli.calls {
				require.Equal(t, workloadCall{"SET", []interface{}{"k", "xy"}}, call)
			}

			snapshot := stats.snapshot()
			require.Len(t, snapshot.Commands, tc.successes)
			require.Equal(t, tc.successes, snapshot.Commands["set"])
			require.Equal(t, tc.keys, snapshot.UniqueKeys)
			require.EqualValues(t, tc.bytes, snapshot.ApproxPayloadBytes)
			require.EqualValues(t, tc.retries, snapshot.TransientRetries)
			if tc.successes == 1 {
				snapshot.Commands["set"] = 42
				require.Equal(t, 1, stats.snapshot().Commands["set"])
			}
		})
	}
}

func TestWorkloadRetriesScriptAfterDialFailure(t *testing.T) {
	cli := &scriptedWorkloadRedis{replies: []workloadReply{
		{err: &net.OpError{Op: "dial", Err: errors.New("connection refused")}}, {value: int64(1)},
	}}
	writer := clusterWriter{cli: cli, stats: &sideRuntime{commands: map[string]int{}, keys: map[string]struct{}{}}}
	require.NoError(t, writer.do("EVAL", "return redis.call('incr',KEYS[1])", 1, "counter"))
	require.Len(t, cli.calls, 2)
	stats := writer.stats.snapshot()
	require.Equal(t, 1, stats.Commands["eval"])
	require.Equal(t, 1, stats.TransientRetries)
}
