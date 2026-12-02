package syncer

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"github.com/alicebob/miniredis/v2/server"
	"io"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/rdb"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	usync "github.com/mgtv-tech/redis-GunYu/pkg/sync"
	"github.com/stretchr/testify/require"
)

type scopedSnapshot struct{ outputTestRDBReader }

func (scopedSnapshot) IsAof() bool { return false }

func TestSnapshotReplayFiltersAcrossDatabases(t *testing.T) {
	for _, dual := range []bool{false, true} {
		s := miniredis.RunT(t)
		cfg := newReplyTestOutput().cfg
		cfg.Redis.Addresses = []string{s.Addr()}
		cfg.Redis.Version = "7.4.1"
		cfg.ReplayRdbParallel = 1
		cfg.BisyncEnabled = dual
		cfg.KeyExists = "replace"
		cfg.TargetDbMap = map[int]int{2: 3}
		cfg.Filter = config.FilterConfig{DbBlacklist: []int{1}, SlotFilter: &config.FilterSlotConfig{KeySlotWhitelist: [][]uint16{{redis.KeyToSlot("accepted")}}}}
		out := NewRedisOutput(cfg)
		var body bytes.Buffer
		for _, row := range []struct {
			db         byte
			key, value string
		}{{1, "accepted", "blocked-db"}, {2, "excluded", "blocked-slot"}, {2, "accepted", "kept"}} {
			body.Write([]byte{0xfe, row.db, 0, byte(len(row.key))})
			body.WriteString(row.key)
			body.WriteByte(byte(len(row.value)))
			body.WriteString(row.value)
		}
		body.WriteByte(0xff)
		rd := scopedSnapshot{outputTestRDBReader{payload: buildOutputTestRDBPayload(t, body.Bytes())}}
		require.NoError(t, out.Send(context.Background(), rd))
		require.False(t, s.DB(1).Exists("accepted"))
		require.False(t, s.DB(3).Exists("excluded"))
		v, err := s.DB(3).Get("accepted")
		require.NoError(t, err)
		require.Equal(t, "kept", v)
		require.EqualValues(t, 2, out.rdbFilterCounterRt.Load())
		if dual {
			require.Equal(t, "1000", s.HGet(cfg.CheckpointName, "r1_offset"))
		} else {
			require.False(t, s.Exists(cfg.CheckpointName))
			sp, err := out.StartPoint(context.Background(), []string{"r1"})
			require.NoError(t, err)
			require.EqualValues(t, 1000, sp.Offset)
		}
	}
}

func TestReplayParserRetainsAcceptedPrefixBeforeControlError(t *testing.T) {
	for _, dual := range []bool{false, true} {
		for _, tc := range []struct {
			name        string
			tail        []string
			raw, reason string
		}{
			{"arity", []string{"SELECT", "1", "2"}, "", "select command len"},
			{"invalid_db", []string{"SELECT", "wrong"}, "", "parse db error"},
			{"not_command", nil, "*1\r\n:42\r\n", "parse error"},
		} {
			t.Run(tc.name+map[bool]string{true: "_bisync", false: "_ordinary"}[dual], func(t *testing.T) {
				out := newReplyTestOutput()
				out.cfg.SyncDelayTestKey = "probe"
				var wire bytes.Buffer
				writeAofCommand(t, &wire, "SAVE")
				writeAofCommand(t, &wire, "PUBLISH", "__sentinel__:hello", "skip")
				writeAofCommand(t, &wire, "SET", "probe", "host_123")
				end := int64(500 + wire.Len())
				if tc.tail != nil {
					writeAofCommand(t, &wire, tc.tail...)
				} else {
					wire.WriteString(tc.raw)
				}
				wait := usync.NewWaitCloser(nil)
				defer wait.Close(nil)
				if dual {
					units := make(chan *bisyncReplayUnit, 4)
					err := out.parseAofReplayUnits(wait, bufio.NewReader(&wire), 500, units)
					require.ErrorContains(t, err, tc.reason)
					require.Len(t, units, 1)
					u := <-units
					require.Equal(t, end, u.EndOffset)
					require.EqualValues(t, 123, u.syncDelayNs())
					require.Equal(t, "host", u.syncDelayHost())
					require.Equal(t, "set", u.Commands[0].Cmd)
				} else {
					q := make(chan cmdExecution, 4)
					err := out.parseAofCommand(wait, bufio.NewReader(&wire), 500, q)
					require.ErrorContains(t, err, tc.reason)
					require.Len(t, q, 1)
					cmd := <-q
					require.Equal(t, end, cmd.Offset)
					require.EqualValues(t, 123, cmd.syncDelayNs)
					require.Equal(t, "host", cmd.syncDelayHost)
					require.Equal(t, "set", cmd.Cmd)
				}
			})
		}
	}

}

func TestOrdinaryAofHsetexTargetBoundary(t *testing.T) {
	for _, tc := range []struct {
		name, version, key string
		wantErr            error
		wantCommands       []string
	}{
		{"unsupported", "7.4.1", "hash", ErrQuit, []string{"incr"}},
		{"filtered", "7.4.1", "excluded:hash", io.EOF, []string{"incr", "incr"}},
		{"native", "8.0.0", "hash", io.EOF, []string{"incr", "hsetex", "incr"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out := newReplyTestOutput()
			out.cfg.Redis.Version = tc.version
			out.outFilter.InsertPrefixKeyBlackList([]string{"excluded:"})
			var stream bytes.Buffer
			writeAofCommand(t, &stream, "INCR", "before")
			writeAofCommand(t, &stream, "HSETEX", tc.key, "PXAT", "4102444800000", "FIELDS", "1", "f", "v")
			const startOffset = 100
			endOffset := startOffset + stream.Len()
			writeAofCommand(t, &stream, "INCR", "after")
			queue := make(chan cmdExecution, 3)
			wait := usync.NewWaitCloser(nil)
			defer wait.Close(nil)
			err := out.parseAofCommand(wait, bufio.NewReader(&stream), startOffset, queue)
			require.ErrorIs(t, err, tc.wantErr)
			if tc.wantErr == ErrQuit {
				require.ErrorContains(t, err, "HSETEX")
				require.ErrorContains(t, err, tc.version)
				require.ErrorContains(t, err, "offset "+strconv.Itoa(endOffset))
			}
			require.Len(t, queue, len(tc.wantCommands))
			for _, want := range tc.wantCommands {
				require.Equal(t, want, (<-queue).Cmd)
			}
		})
	}
}

func TestBisyncIncompleteTransactionsEmitNoUnit(t *testing.T) {
	for _, tc := range []struct {
		cmds [][]string
		want string
	}{
		{[][]string{{"MULTI"}, {"INCR", "k"}}, "unexpected EOF"},
		{[][]string{{"MULTI"}, {"MULTI"}}, "nested MULTI"},
		{[][]string{{"EXEC"}}, "EXEC without MULTI"},
	} {
		var wire bytes.Buffer
		for _, cmd := range tc.cmds {
			writeAofCommand(t, &wire, cmd...)
		}
		q := make(chan *bisyncReplayUnit, 3)
		wait := usync.NewWaitCloser(nil)
		err := newReplyTestOutput().parseAofReplayUnits(wait, bufio.NewReader(&wire), 11, q)
		wait.Close(nil)
		require.ErrorIs(t, err, ErrCorrupted)
		require.ErrorContains(t, err, tc.want)
		require.Empty(t, q)
	}
}

func TestReplayValidatesTransactionEnvelopeBeforeAcceptingUnit(t *testing.T) {
	out := newReplyTestOutput()
	unit := &bisyncReplayUnit{Commands: []bisyncAofCommand{{Cmd: "restore", Args: [][]byte{[]byte("k")}}}}
	denied := common.RedisError("WRONGTYPE contains a list")
	for _, tc := range []struct {
		replies []interface{}
		want    string
	}{
		{nil, "reply count"}, {[]interface{}{"NO", "QUEUED", "QUEUED", nil}, "MULTI"},
		{[]interface{}{"OK", "NO", "QUEUED", nil}, "QUEUED"},
		{[]interface{}{"OK", "QUEUED", "QUEUED", denied}, "exec reply error"},
		{[]interface{}{"OK", "QUEUED", "QUEUED", nil}, "EXEC reply type"},
		{[]interface{}{"OK", "QUEUED", "QUEUED", []interface{}{1}}, "inner reply count"},
		{[]interface{}{"OK", "QUEUED", "QUEUED", []interface{}{"OK", denied}}, "command reply error"},
	} {
		require.ErrorContains(t, out.validateBisyncExecReplies(tc.replies, 2), tc.want)
		require.ErrorContains(t, out.validateBisyncRdbExecReplies(unit, tc.replies), tc.want)
	}
}

func TestReplayConnectionFailureLeavesRecoveryState(t *testing.T) {
	out := newReplyTestOutput()
	cfg := out.cfg
	cfg.ReplayRdbParallel = 1
	cfg.EnableResumeFromBreakPoint = true
	for _, dual := range []bool{false, true} {
		cfg.BisyncEnabled = dual
		out = NewRedisOutput(cfg)
		down := errors.New("target unavailable")
		out.newRedisConn = func(context.Context) (client.Redis, error) { return nil, down }
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		rd := scopedSnapshot{outputTestRDBReader{payload: buildOutputTestRDBPayload(t, []byte{0xff})}}
		err := out.Send(ctx, rd)
		require.Error(t, err)
		require.Zero(t, out.bisyncSeq.Load())
		require.EqualValues(t, -1, out.bisyncOffset.Load())
		_, err = out.StartPoint(ctx, []string{"r1"})
		require.ErrorIs(t, err, down)
	}
}

func TestBisyncUnknownCommandResolutionFailures(t *testing.T) {
	down := errors.New("source unavailable")
	for _, tc := range []struct {
		reply interface{}
		err   error
		want  string
	}{
		{nil, down, "command getkeys failed"}, {int64(17), nil, "decode command getkeys"},
		{[]interface{}{}, nil, ""},
	} {
		f := &fakeBisyncKeyIntrospector{reply: tc.reply, err: tc.err}
		keys, ok, err := resolveBisyncCommandKeys(f, "custom.test", [][]byte{[]byte("k")})
		require.Empty(t, keys)
		require.False(t, ok)
		if tc.want != "" {
			require.ErrorContains(t, err, tc.want)
		} else {
			require.NoError(t, err)
		}
	}
	out := newReplyTestOutput()
	out.newRedisConn = func(context.Context) (client.Redis, error) { return nil, io.ErrClosedPipe }
	resolve, closeConn := out.newBisyncCommandKeyResolver()
	defer closeConn()
	_, ok, err := resolve("custom.test", [][]byte{[]byte("k")})
	require.False(t, ok)
	require.ErrorIs(t, err, io.ErrClosedPipe)
}

func TestPartialGlobalTargetSetupReleasesOpenedPeers(t *testing.T) {
	failed := errors.New("unavailable shard")
	cleanup := errors.New("close failed")
	for _, closeErr := range []error{nil, cleanup} {
		first := &fakeTxnRedis{closeErr: closeErr}
		out := newReplyTestOutput()
		var visited []string
		out.newRedisConnToAddress = func(_ context.Context, addr string) (client.Redis, error) {
			visited = append(visited, addr)
			if addr == "first" {
				return first, nil
			}
			return nil, failed
		}
		peers, err := out.newBisyncRdbGlobalExecTargets(context.Background(), []bisyncRdbGlobalTarget{{Address: "first"}, {Address: "second"}, {Address: "third"}})
		require.Nil(t, peers)
		require.ErrorIs(t, err, failed)
		require.Equal(t, []string{"first", "second"}, visited)
		require.Equal(t, 1, first.closeCnt)
		if closeErr != nil {
			require.ErrorIs(t, err, cleanup)
		}
	}
}

func TestPipelineWorkerFallbackAtTopologyBoundaries(t *testing.T) {
	out := newReplyTestOutput()
	out.cfg.Redis.Type = config.RedisTypeCluster
	for _, tc := range []struct{ configured, want int }{{3, 3}, {20000, 16384}} {
		out.cfg.Parallelism = tc.configured
		require.Equal(t, tc.want, out.bisyncPipelineWorkerCount(context.Background()))
	}
	out.cfg.Parallelism = 0
	out.newRedisConn = func(context.Context) (client.Redis, error) { return nil, io.ErrClosedPipe }
	require.Equal(t, 1, out.bisyncPipelineWorkerCount(context.Background()))
	out.newRedisConn = func(context.Context) (client.Redis, error) { return &fakeTxnRedis{}, nil }
	require.Equal(t, 1, out.bisyncPipelineWorkerCount(context.Background()))
}

func TestModuleRestoreRefusalExplainsReplayBoundary(t *testing.T) {
	out := newReplyTestOutput()
	out.cfg.ReplayRdbEnableRestore = true
	out.cfg.MaxProtoBulkLen = 10
	for _, tc := range []struct {
		p      *fakeRdbParser
		reason string
	}{
		{&fakeRdbParser{otype: rdb.RdbObjectModule}, "cannot be restored"},
		{&fakeRdbParser{otype: rdb.RdbObjectModule, canRestore: true, dumpSize: 11}, "exceeds max proto"},
		{&fakeRdbParser{otype: rdb.RdbObjectModule, canRestore: true, dumpSize: 9, splited: true}, "split across"},
	} {
		e := &rdb.BinEntry{Key: []byte("module"), ObjectParser: tc.p}
		unit, _, err := out.buildBisyncRdbReplayUnit(&fakeTxnRedis{}, 100, e, newBisyncRdbReplayState())
		require.Nil(t, unit)
		require.ErrorContains(t, err, tc.reason)
	}
}

func TestRestoredObjectCarriesOnlySupportedMetadata(t *testing.T) {
	e := &rdb.BinEntry{Key: []byte("old"), ExpireAt: 1, Freq: 11, IdleTime: 42, ObjectParser: &fakeRdbParser{dumpValue: []byte("dump")}}
	for _, tc := range []struct {
		version string
		extras  []string
	}{{"4.0", []string{"REPLACE"}}, {"7.4.1", []string{"IDLETIME", "42", "FREQ", "11", "REPLACE"}}} {
		cmds, err := captureBisyncRdbRestoreCommand(tc.version, "replace", e, []byte("new"))
		require.NoError(t, err)
		require.Len(t, cmds, 1)
		args := []string{}
		for _, a := range cmds[0].Args {
			args = append(args, string(a))
		}
		require.Equal(t, append([]string{"new", "1", "dump"}, tc.extras...), args)
	}
}

func TestInputDelayProbeRetriesAfterWriteFailure(t *testing.T) {
	cfg := streamTestConfig(t)
	cfg.Input.SyncDelayTestKey = "delay-probe"
	srv := miniredis.RunT(t)
	var writes atomic.Int32
	srv.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
		if strings.EqualFold(cmd, "set") && len(args) == 2 && args[0] == "delay-probe" && writes.Add(1) == 1 {
			p.WriteError("ERR unavailable")
			return true
		}
		return false
	})
	source := config.RedisConfig{Type: config.RedisTypeStandalone, Otype: config.RedisTypeStandalone, Addresses: []string{srv.Addr()}}
	input := NewRedisInput(source)
	wait := usync.NewWaitCloser(nil)
	defer wait.Close(nil)
	start := time.Now().UnixNano()
	input.checkSyncDelay(wait, source)
	require.Eventually(t, func() bool { return srv.Exists("delay-probe") }, 6*time.Second, 10*time.Millisecond)
	value, err := srv.Get("delay-probe")
	require.NoError(t, err)
	host, ns, ok := strings.Cut(value, "_")
	require.True(t, ok)
	require.Equal(t, srv.Addr(), host)
	stamp, err := strconv.ParseInt(ns, 10, 64)
	require.NoError(t, err)
	require.GreaterOrEqual(t, stamp, start)
	require.LessOrEqual(t, stamp, time.Now().UnixNano())
	require.GreaterOrEqual(t, writes.Load(), int32(2))
}

func TestShardDirectConnectionUsesOnlySelectedAddress(t *testing.T) {
	source, other := miniredis.RunT(t), miniredis.RunT(t)
	cfg := newReplyTestOutput().cfg
	cfg.Redis.Type = config.RedisTypeCluster
	cfg.Redis.Addresses = []string{other.Addr()}
	out := NewRedisOutput(cfg)
	c, err := out.NewRedisConnToAddress(context.Background(), source.Addr())
	require.NoError(t, err)
	defer c.Close()
	_, err = c.Do("INCRBY", "counter", 5)
	require.NoError(t, err)
	v, err := source.Get("counter")
	require.NoError(t, err)
	require.Equal(t, "5", v)
	require.False(t, other.Exists("counter"))
	require.Equal(t, config.RedisTypeCluster, out.cfg.Redis.Type)
	require.Equal(t, other.Addr(), out.cfg.Redis.Address())
}
