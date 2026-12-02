package workloadtest

import (
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/mgtv-tech/redis-GunYu/config"
	redisclient "github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	"github.com/stretchr/testify/require"
)

type lostWorkloadExecReply struct {
	redisclient.Redis
	completed int
}

type discardFirstCompletedExec struct {
	common.CmdBatcher
	owner *lostWorkloadExecReply
}

func (c *lostWorkloadExecReply) NewTxnBatcher() common.CmdBatcher {
	return &discardFirstCompletedExec{CmdBatcher: c.Redis.NewTxnBatcher(), owner: c}
}

func (b *discardFirstCompletedExec) Exec() ([]interface{}, error) {
	replies, err := b.CmdBatcher.Exec()
	if err != nil {
		return replies, err
	}
	b.owner.completed++
	if b.owner.completed == 1 {
		return nil, io.ErrUnexpectedEOF
	}
	return replies, nil
}

// CheckLostExecReply verifies accounting when Redis committed a workload transaction
// before the caller lost its reply.
func CheckLostExecReply(t *testing.T, write func(redisclient.Redis) (error, int, int)) {
	t.Helper()
	db := miniredis.RunT(t)
	c, err := redisclient.NewRedis(config.RedisConfig{Type: config.RedisTypeCluster, Addresses: []string{db.Addr()}})
	require.NoError(t, err)
	fault := &lostWorkloadExecReply{Redis: c}
	defer c.Close()
	writeErr, confirmed, retries := write(fault)
	var counter string
	var list []string
	for _, k := range db.Keys() {
		switch db.Type(k) {
		case "hash":
			counter = db.HGet(k, "counter")
		case "list":
			list, err = db.List(k)
			require.NoError(t, err)
		}
	}
	t.Logf("writeErr=%v completed_EXECs=%d hash_counter=%q list=%q counted_EXECs=%d retries=%d", writeErr, fault.completed, counter, list, confirmed, retries)
	if !errors.Is(writeErr, io.ErrUnexpectedEOF) || !strings.Contains(strings.ToLower(writeErr.Error()), "unknown") {
		t.Errorf("expected a wrapped EOF identifying the unknown outcome, got %v", writeErr)
	}
	if fault.completed != 1 || counter != "1" || len(list) != 1 || list[0] != "txn-item:000007" {
		t.Errorf("expected a single applied transaction, got %d completed EXECs, counter %q, list %q", fault.completed, counter, list)
	}
	if retries != 0 || confirmed != 0 {
		t.Errorf("expected zero retries and zero confirmed commands, got retries=%d confirmed=%d", retries, confirmed)
	}
}
