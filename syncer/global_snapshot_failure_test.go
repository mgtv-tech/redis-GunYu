package syncer

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/rdb"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/stretchr/testify/require"
)

type corruptGlobalParser struct{ fakeRdbParser }

func (p corruptGlobalParser) ExecCmd(rdb.RdbObjExecutor) { panic("invalid snapshot encoding") }
func TestGlobalSnapshotReportsFailureAndClosesOpenedPrimaries(t *testing.T) {
	for _, stage := range []string{"discover", "open", "parse", "producer", "queue", "cancel"} {
		t.Run(stage, func(t *testing.T) {
			ro := newReplyTestOutput()
			ro.cfg.Redis = newBisyncRdbTestClusterConfig("first", "second")
			cause := errors.New("target interrupted")
			closeErr := errors.New("close interrupted")
			ro.newRedisConn = func(context.Context) (client.Redis, error) {
				if stage == "discover" {
					return nil, cause
				}
				return &fakeTxnRedis{}, nil
			}
			first := &fakeTxnRedis{}
			second := &fakeTxnRedis{}
			ro.newRedisConnToAddress = func(_ context.Context, addr string) (client.Redis, error) {
				if addr == "first" {
					if stage == "open" {
						first.closeErr = closeErr
					}
					return first, nil
				}
				if stage == "open" {
					return nil, cause
				}
				if stage == "queue" {
					f := &fakeBisyncPipelineRedisFactory{}
					return &rejectedUnitWorker{f.newRedis(config.RedisTypeStandalone), "function"}, nil
				}
				return second, nil
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			q := make(chan *rdb.BinEntry, 3)
			if stage == "cancel" {
				cancel()
			} else {
				q <- &rdb.BinEntry{}
				switch stage {
				case "producer":
					q <- &rdb.BinEntry{Err: cause}
				case "parse":
					q <- &rdb.BinEntry{ObjectParser: &corruptGlobalParser{}}
				case "queue":
					q <- &rdb.BinEntry{ObjectParser: &fakeRdbParser{otype: rdb.RdbObjectFunction, cmds: []fakeRdbExecCmd{{cmd: "function", args: []interface{}{"restore", "payload"}}}}}
				}
				close(q)
			}
			err := ro.rdbReplayBisyncGlobal(ctx, "run", 95, q)
			require.Error(t, err)
			switch stage {
			case "discover":
				require.Zero(t, first.closeCnt)
				require.ErrorIs(t, err, cause)
			case "open":
				require.ErrorIs(t, err, cause)
				require.ErrorIs(t, err, closeErr)
				require.Equal(t, 1, first.closeCnt)
			case "cancel":
				require.ErrorIs(t, err, context.Canceled)
			case "queue":
				require.ErrorContains(t, err, "queue refused")
			case "parse":
				require.ErrorContains(t, err, "invalid snapshot encoding")
			case "producer":
				require.ErrorIs(t, err, cause)
			}
			if stage != "open" && stage != "discover" {
				require.Equal(t, 1, first.closeCnt)
			}
			require.Zero(t, ro.bisyncGeneration.Load())
		})
	}
}
func TestClusterSnapshotFansOutLuaBeforeSavingCheckpoint(t *testing.T) {
	a, b := miniredis.RunT(t), miniredis.RunT(t)
	ro := newReplyTestOutput()
	ro.cfg.BisyncEnabled = true
	ro.cfg.ReplayRdbParallel = 2
	ro.cfg.Redis = newBisyncRdbTestClusterConfig(a.Addr(), b.Addr())
	connect := func(addr string) (client.Redis, error) {
		return client.NewRedis(config.RedisConfig{Type: config.RedisTypeStandalone, Addresses: []string{addr}})
	}
	ro.newRedisConn = func(context.Context) (client.Redis, error) { return connect(a.Addr()) }
	ro.newRedisConnToAddress = func(_ context.Context, addr string) (client.Redis, error) { return connect(addr) }
	body := append([]byte{0xfa, 3, 'l', 'u', 'a', 8}, []byte("return 7")...)
	body = append(body, 0xff)
	rd := scopedSnapshot{outputTestRDBReader{payload: buildOutputTestRDBPayload(t, body)}}
	require.NoError(t, ro.sendRdb(context.Background(), rd))
	for _, s := range []*miniredis.Miniredis{a, b} {
		c, err := connect(s.Addr())
		require.NoError(t, err)
		res, err := c.Do("EVALSHA", "59b6ab2fbe0ee4b25733de0f62e6cda4899ef8e9", 0)
		c.Close()
		require.NoError(t, err)
		require.EqualValues(t, 7, res)
	}
	require.Equal(t, "1000", a.HGet(ro.cfg.CheckpointName, "r1_offset"))
}
func TestExpandedSnapshotPreservesTTLAndRewritesOnlyBusinessKey(t *testing.T) {
	key := []byte("{k}")
	target := []byte("k")
	e := &rdb.BinEntry{Key: key, ExpireAt: uint64(time.Now().Add(time.Minute).UnixMilli()), ObjectParser: &fakeRdbParser{cmds: []fakeRdbExecCmd{{cmd: "mset", args: []interface{}{key, 17, "other", nil}}, {cmd: "ping"}}}}
	cmds, err := captureBisyncRdbExpandedCommands(e, key, target)
	require.NoError(t, err)
	require.Len(t, cmds, 3)
	require.Equal(t, [][]byte{target, []byte("17"), []byte("other"), nil}, cmds[0].Args)
	require.Equal(t, "pexpire", cmds[2].Cmd)
	ttl, err := strconv.Atoi(string(cmds[2].Args[1]))
	require.NoError(t, err)
	require.Positive(t, ttl)
	require.LessOrEqual(t, ttl, 60000)
}
