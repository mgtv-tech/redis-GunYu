//go:build integration

package syncer

import (
	"bufio"
	"bytes"
	"context"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/checkpoint"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	"github.com/stretchr/testify/require"
)

type cancelAfterRdbTxn struct {
	common.CmdBatcher
	cancel context.CancelFunc
}

func (b cancelAfterRdbTxn) Exec() ([]interface{}, error) {
	replies, err := b.CmdBatcher.Exec()
	if err == nil {
		b.cancel()
	}
	return replies, err
}

type cancelAfterRdbWrite struct {
	client.Redis
	cancel context.CancelFunc
}

func (c cancelAfterRdbWrite) NewTxnBatcher() common.CmdBatcher {
	return cancelAfterRdbTxn{c.Redis.NewTxnBatcher(), c.cancel}
}

type cancelTestRdbReader struct {
	ChannelReader
	payload []byte
}

func (r cancelTestRdbReader) IoReader() *bufio.Reader {
	return bufio.NewReader(bytes.NewReader(r.payload))
}
func (r cancelTestRdbReader) RunId() string { return "cancelled-rdb" }
func (r cancelTestRdbReader) Size() int64   { return int64(len(r.payload)) }
func (r cancelTestRdbReader) Left() int64   { return 1000 }

func TestCancelledBisyncRdbKeepsLastCompletedRoot(t *testing.T) {
	addr := os.Getenv("TEST_REDIS_ADDR")
	if addr == "" && os.Getenv("REQUIRE_REDIS_INTEGRATION") != "1" {
		t.Skip("set TEST_REDIS_ADDR for standalone Redis")
	}
	require.NotEmpty(t, addr)
	cfg := config.RedisConfig{Addresses: []string{addr}, Type: config.RedisTypeStandalone}
	cli, err := client.NewRedis(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = cli.Close() })
	ns, err := checkpoint.NewBisyncCheckpointName()
	require.NoError(t, err)
	reader := cancelTestRdbReader{}
	t.Cleanup(func() { _, _ = cli.Do("del", ns, checkpoint.BisyncMarkerKey(ns, checkpoint.BisyncSlotTag(0))) })
	require.NoError(t, checkpoint.SetCheckpoint(cli, &checkpoint.CheckpointInfo{
		Key: ns, RunId: reader.RunId(), Offset: 50, BisyncGeneration: 2, BisyncRootRunID: reader.RunId(),
	}))

	var body []byte
	prefix := "cancel:" + strings.TrimPrefix(ns, checkpoint.BisyncCheckpointKeyPrefix+":") + ":"
	// RDB short strings have a one-byte length prefix. Keep the keys unique
	// across test runs without using the reserved checkpoint prefix.
	for i := 0; i < 32; i++ {
		key := prefix + strconv.Itoa(i)
		t.Cleanup(func() { _, _ = cli.Do("del", key) })
		body = append(body, 0, byte(len(key)))
		body = append(body, key...)
		body = append(body, 1, 'v')
	}
	reader.payload = buildOutputTestRDBPayload(t, append(body, 0xff))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ro := NewRedisOutput(RedisOutputConfig{
		CheckpointName: ns, BisyncEnabled: true, ReplayMode: config.ReplayModeSync, ReplayRdbParallel: 1, Redis: cfg,
	})
	ro.bisyncGeneration.Store(2)
	ro.bisyncSeq.Store(5)
	ro.bisyncOffset.Store(50)
	ro.newRedisConn = func(context.Context) (client.Redis, error) {
		conn, err := client.NewRedis(cfg)
		if err != nil {
			return nil, err
		}
		return cancelAfterRdbWrite{conn, cancel}, nil
	}
	require.ErrorIs(t, ro.SendRdb(ctx, reader), context.Canceled)
	value, err := common.String(cli.Do("get", prefix+"0"))
	require.NoError(t, err)
	require.Equal(t, "v", value)
	root, _, err := checkpoint.GetCheckpoint(cli, ns, []string{reader.RunId()})
	require.NoError(t, err)
	require.Equal(t, int64(50), root.Offset)
	require.Equal(t, int64(2), root.BisyncGeneration)
	require.Equal(t, int64(2), ro.bisyncGeneration.Load())
	require.Equal(t, int64(5), ro.bisyncSeq.Load())
	require.Equal(t, int64(50), ro.bisyncOffset.Load())
}
