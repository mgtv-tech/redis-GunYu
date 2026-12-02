package workload

import (
	"errors"
	"fmt"
	"io"
	"net"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	"github.com/stretchr/testify/require"
)

func TestRetryWriteDistinguishesDialAndLostReply(t *testing.T) {
	dial := fmt.Errorf("connect target: %w", &net.OpError{Op: "dial", Net: "tcp", Err: io.ErrUnexpectedEOF})
	for _, tc := range []struct {
		cmd             string
		args            []interface{}
		retryAfterWrite bool
	}{
		{"set", []interface{}{"key", "value"}, true},
		{"SET", []interface{}{"key", "value", "NX"}, false},
		{"SET", []interface{}{"key", "value", "EX", 2}, false},
		{"SET", []interface{}{"key", "value", "PX", 300, "XX"}, false},
		{"HSET", []interface{}{"hash", "field", "value"}, true},
		{"SADD", []interface{}{"set", "v"}, true},
		{"DEL", []interface{}{"key"}, true},
		{"PERSIST", []interface{}{"key"}, true},
		{"INCRBY", []interface{}{"key", 7}, false},
		{"EVAL", []interface{}{"return redis.call('INCR',KEYS[1])", 1, "key"}, false},
		{"RPUSH", []interface{}{"key", "token"}, false},
	} {
		t.Run(fmt.Sprint(tc.cmd, tc.args), func(t *testing.T) {
			require.True(t, CanRetryWrite(tc.cmd, tc.args, dial))
			require.Equal(t, tc.retryAfterWrite, CanRetryWrite(tc.cmd, tc.args, &net.OpError{Op: "read", Net: "tcp", Err: io.ErrUnexpectedEOF}))
		})
	}
}

type workloadTestClient struct {
	client.Redis
	batch common.CmdBatcher
}

func (c workloadTestClient) NewTxnBatcher() common.CmdBatcher { return c.batch }

type workloadTestBatch struct {
	common.CmdBatcher
	queueReject string
	unwrapFrame bool
	terminalErr error
}

func (b workloadTestBatch) Put(cmd string, args ...interface{}) error {
	if cmd == b.queueReject {
		return fmt.Errorf("cannot queue %s", cmd)
	}
	return b.CmdBatcher.Put(cmd, args...)
}

func (b workloadTestBatch) Exec() ([]interface{}, error) {
	if b.terminalErr != nil {
		return nil, b.terminalErr
	}
	replies, err := b.CmdBatcher.Exec()
	var frame *common.TxnReplyError
	if b.unwrapFrame && errors.As(err, &frame) {
		return frame.Replies, nil
	}
	return replies, err
}

func TestTransactionDistinguishesLocalFailureFromPartialExec(t *testing.T) {
	s := miniredis.RunT(t)
	c, err := client.NewRedis(config.RedisConfig{Type: config.RedisTypeStandalone, Addresses: []string{s.Addr()}})
	require.NoError(t, err)
	defer c.Close()
	for _, cmd := range []string{"set", "hincrby", "rpush"} {
		key := "queue:" + cmd
		local, err := ExecTransaction(workloadTestClient{c, workloadTestBatch{CmdBatcher: c.NewTxnBatcher(), queueReject: cmd}}, key, 1)
		require.ErrorContains(t, err, "cannot queue "+cmd)
		require.True(t, local)
		for _, suffix := range []string{":string", ":hash", ":list"} {
			require.False(t, s.Exists(key+suffix))
		}
		local, err = ExecTransaction(c, key, 1)
		require.NoError(t, err)
		require.False(t, local)
		require.Equal(t, "1", s.HGet(key+":hash", "counter"))
	}
	for _, raw := range []bool{false, true} {
		key := fmt.Sprintf("partial:%v", raw)
		s.HSet(key+":hash", "counter", "not an integer")
		local, err := ExecTransaction(workloadTestClient{c, workloadTestBatch{CmdBatcher: c.NewTxnBatcher(), unwrapFrame: raw}}, key, 9)
		require.Error(t, err)
		require.False(t, local)
		require.NotContains(t, err.Error(), "unknown")
		v, err := s.Get(key + ":string")
		require.NoError(t, err)
		require.Equal(t, "txn:000009", v)
		require.Equal(t, "not an integer", s.HGet(key+":hash", "counter"))
		items, err := s.List(key + ":list")
		require.NoError(t, err)
		require.Equal(t, []string{"txn-item:000009"}, items)
	}
	const key = "denied"
	rejected := common.RedisError("NOPERM EXEC denied")
	local, err := ExecTransaction(workloadTestClient{c, workloadTestBatch{CmdBatcher: c.NewTxnBatcher(), terminalErr: rejected}}, key, 3)
	require.ErrorIs(t, err, rejected)
	require.False(t, local)
	require.False(t, s.Exists(key+":string"))
}
