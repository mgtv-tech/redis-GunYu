package syncer

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/rdb"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/checkpoint"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/proto"
	usync "github.com/mgtv-tech/redis-GunYu/pkg/sync"
	"github.com/stretchr/testify/require"
)

func streamTestConfig(t *testing.T) *config.SyncConfig {
	t.Helper()
	// Initialize the same RDB limiter used by the sync command. Isolate the
	// config pointers so loading defaults cannot mutate another test's settings.
	cfg := config.GetSyncerConfig()
	saved := *cfg
	*cfg = config.SyncConfig{}
	t.Cleanup(func() { *cfg = saved })
	dir := t.TempDir()
	path := filepath.Join(dir, "sync.yaml")
	yaml := fmt.Sprintf(`server: {listen: "127.0.0.1:18000"}
input: {redis: {type: standalone, addresses: ["127.0.0.1:6379"]}}
output: {redis: {type: standalone, addresses: ["127.0.0.1:6379"]}, replay: {resumeFromBreakPoint: true, batchCmdCount: 1}}
channel: {storer: {dirPath: %q}}
`, dir)
	require.NoError(t, os.WriteFile(path, []byte(yaml), 0600))
	require.NoError(t, config.InitSyncerConfig(path))
	return cfg
}

func TestInputStreamResumesInsideAOFCommand(t *testing.T) {
	cfg := streamTestConfig(t)

	ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	defer ln.Close()
	input := NewRedisInput(config.RedisConfig{Addresses: []string{ln.Addr().String()}, Type: config.RedisTypeStandalone})
	defer input.Stop()
	cache := NewMemoryChannel(MemoryConf{InputId: t.Name(), LogSize: 4096, MaxSize: 1 << 20})
	defer cache.Close()
	input.SetChannel(cache)
	input.SetOutput(&syncMetaTestOutput{start: StartPoint{RunId: "?", Offset: -1}})

	var wire bytes.Buffer
	writeAofCommand(t, &wire, "RPUSH", "log", "a\x00b")
	const cut = 11
	session := func(psync []string, response string, ack int) {
		t.Helper()
		input.fsm.Reset()
		wait := usync.NewWaitCloser(nil)
		defer wait.Close(nil)
		fetched := make(chan StartPoint, 1)
		go func() { fetched <- input.fetchInput(wait) }()
		deadline := time.Now().Add(8 * time.Second)
		require.NoError(t, ln.SetDeadline(deadline))
		c, err := ln.AcceptTCP()
		require.NoError(t, err)
		defer c.Close()
		require.NoError(t, c.SetDeadline(deadline))
		r := proto.NewReader(c, 4096)
		const info = "master_replid:r1\r\nmaster_replid2:r0\r\n"
		for _, step := range []struct {
			want  []string
			reply string
		}{
			{[]string{"ping"}, "+PONG\r\n"},
			{[]string{"info", "replication"}, fmt.Sprintf("$%d\r\n%s\r\n", len(info), info)},
			{[]string{"replconf", "listening-port", strconv.Itoa(cfg.Server.ListenPort)}, "+OK\r\n"},
			{[]string{"replconf", "capa", "psync2"}, "+OK\r\n"}, {psync, response},
		} {
			cmd, err := common.Strings(r.ReadReply())
			require.NoError(t, err)
			require.Equal(t, step.want, cmd)
			_, err = io.WriteString(c, step.reply)
			require.NoError(t, err)
		}
		if ack >= 0 {
			cmd, err := common.Strings(r.ReadReply())
			require.NoError(t, err)
			require.Equal(t, []string{"replconf", "ack", strconv.Itoa(ack)}, cmd)
		}
		require.NoError(t, c.CloseWrite())
		select {
		case <-fetched:
		case <-time.After(time.Until(deadline)):
			t.Fatal("fetch did not finish")
		}
		select {
		case <-wait.Done():
		case <-time.After(time.Until(deadline)):
			t.Fatal("input did not observe source EOF")
		}
		wait.WgWait()
		require.ErrorIs(t, wait.Error(), io.EOF)
		require.Empty(t, cfg.Input.RdbLimiter())
	}
	session([]string{"psync", "?", "-1"}, "+FULLRESYNC r1 200\r\n$5\r\nabc", -1)
	left, size := cache.GetRdb("r1")
	require.EqualValues(t, -1, left)
	require.EqualValues(t, -1, size)
	session([]string{"psync", "?", "-1"}, "+FULLRESYNC r1 200\r\n$5\r\nhello"+wire.String()[:cut], 200+cut)
	left, size = cache.GetRdb("r1")
	require.EqualValues(t, 200, left)
	require.EqualValues(t, 5, size)
	session([]string{"psync", "r1", strconv.Itoa(201 + cut)}, "+CONTINUE r1\r\n"+wire.String()[cut:], 200+wire.Len())
	sp, err := cache.StartPoint([]string{"r1"})
	require.NoError(t, err)
	require.EqualValues(t, 200+wire.Len(), sp.Offset)
	reader, err := cache.NewReader(Offset{RunId: "r1", Offset: 200})
	require.NoError(t, err)
	wait := usync.NewWaitCloser(nil)
	defer wait.Close(nil)
	reader.Start(wait)
	defer reader.Close()
	data := make([]byte, wire.Len())
	_, err = io.ReadFull(reader.IoReader(), data)
	require.NoError(t, err)
	require.Equal(t, wire.Bytes(), data)
}

type replayStreamReader struct {
	outputTestRDBReader
	stream *bufio.Reader
	offset int64
}

func (r replayStreamReader) IsAof() bool             { return true }
func (r replayStreamReader) Left() int64             { return r.offset }
func (r replayStreamReader) IoReader() *bufio.Reader { return r.stream }

func TestOutputRestartsFromAcceptedFrame(t *testing.T) {
	target := miniredis.RunT(t)
	const cp = "resume-test"
	// miniredis implements Redis data commands but only INFO clients.
	target.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
		if strings.EqualFold(cmd, "info") && len(args) == 1 && args[0] == "keyspace" {
			p.WriteBulk("# Keyspace\r\ndb0:keys=2,expires=0\r\n")
			return true
		}
		return false
	})
	cfg := newReplyTestOutput().cfg
	cfg.InputName = t.Name()
	cfg.Redis.Addresses = []string{target.Addr()}
	cfg.Redis.Version = "7.4.1"
	cfg.CheckpointName = cp
	cfg.EnableResumeFromBreakPoint = true
	cfg.CanTransaction = true
	cfg.ReplayRdbParallel = 1
	cfg.KeyExists = "error"
	cfg.Stats.DisableLog = true
	payload := buildOutputTestRDBPayload(t, []byte{rdb.RdbTypeString, 1, 'k', 1, '7', rdb.RdbFlagEOF})
	reader := outputTestRDBReader{payload: payload}
	require.NoError(t, target.Set("k", "old"))
	target.HSet(cp, "r1_offset", "50")
	out := NewRedisOutput(cfg)
	err := out.SendRdb(context.Background(), reader)
	require.ErrorContains(t, err, "exist")
	require.Equal(t, "50", target.HGet(cp, "r1_offset"))
	v, err := target.Get("k")
	require.NoError(t, err)
	require.Equal(t, "old", v)
	cfg.KeyExists = "replace"
	out = NewRedisOutput(cfg)
	require.NoError(t, out.SendRdb(context.Background(), reader))
	require.Equal(t, "1000", target.HGet(cp, "r1_offset"))
	v, err = target.Get("k")
	require.NoError(t, err)
	require.Equal(t, "7", v)

	apply := func(start int64, delta string, breakFrame bool) int64 {
		t.Helper()
		out := NewRedisOutput(cfg)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		sp, err := out.StartPoint(ctx, []string{"r1"})
		require.NoError(t, err)
		require.Equal(t, StartPoint{RunId: "r1", Offset: start}, sp)
		var frame bytes.Buffer
		writeAofCommand(t, &frame, "INCRBY", "k", delta)
		end := start + int64(frame.Len())
		r, w := io.Pipe()
		defer r.Close()
		defer w.Close()
		done := make(chan error, 1)
		go func() { done <- out.SendAof(ctx, replayStreamReader{stream: bufio.NewReader(r), offset: start}) }()
		_, err = w.Write(frame.Bytes())
		require.NoError(t, err)
		require.Eventually(t, func() bool { return target.HGet(cp, "r1_offset") == strconv.FormatInt(end, 10) }, 3*time.Second, 5*time.Millisecond)
		if breakFrame {
			_, err = io.WriteString(w, "*2\r\n$5\r\nIN")
			require.NoError(t, err)
			require.NoError(t, w.Close())
		} else {
			cancel()
		}
		select {
		case err = <-done:
			if breakFrame {
				require.ErrorIs(t, err, io.ErrUnexpectedEOF)
			} else {
				require.ErrorIs(t, err, context.Canceled)
				require.ErrorIs(t, err, ErrRestart)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("AOF sender did not exit")
		}
		require.Equal(t, strconv.FormatInt(end, 10), target.HGet(cp, "r1_offset"))
		return end
	}
	end := apply(1000, "3", true)
	v, err = target.Get("k")
	require.NoError(t, err)
	require.Equal(t, "10", v)
	apply(end, "2", false)
	v, err = target.Get("k")
	require.NoError(t, err)
	require.Equal(t, "12", v)
	for _, key := range target.Keys() {
		require.NotContains(t, key, "redis-gunyu-bisync:")
	}
}

func TestLeaderReopensDiskStreamAtCommittedOffset(t *testing.T) {
	cfg := streamTestConfig(t)
	source, target := miniredis.RunT(t), miniredis.RunT(t)
	cfg.Input.Redis.Addresses = []string{source.Addr()}
	cfg.Output.Redis.Addresses = []string{target.Addr()}
	cfg.Input.SyncDelayTestKey = ""
	cfg.Output.Replay.Stats.DisableLog = true
	const cp = config.CheckpointKey
	target.HSet(config.CheckpointKeyHashKey, "r1", cp)
	target.HSet(cp, "r1_runid", "r1", "r1_offset", "1000", "r1_version", config.Version)
	require.NoError(t, target.Set("k", "7"))
	target.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
		if strings.EqualFold(cmd, "info") && len(args) == 1 && args[0] == "keyspace" {
			p.WriteBulk("# Keyspace\r\ndb0:keys=3,expires=0\r\n")
			return true
		}
		return false
	})
	// Each new leader must request exactly the first byte after the last
	// accepted command, including after reopening the same disk channel.
	start := int64(1000)
	for _, step := range []struct{ delta, value string }{{"3", "10"}, {"2", "12"}} {
		var frame bytes.Buffer
		writeAofCommand(t, &frame, "INCRBY", "k", step.delta)
		psync := make(chan []string, 1)
		source.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
			switch strings.ToLower(cmd) {
			case "info":
				p.WriteBulk("master_replid:r1\r\nmaster_replid2:r0\r\n")
			case "replconf":
				if len(args) > 0 && args[0] != "ack" {
					p.WriteOK()
				}
			case "psync":
				select {
				case psync <- args:
				default:
				}
				p.WriteRaw("+CONTINUE r1\r\n" + frame.String())
			default:
				return false
			}
			return true
		})
		s := NewSyncer(SyncerConfig{Input: *cfg.Input.Redis, Output: *cfg.Output.Redis, Channel: *cfg.Channel, CanTransaction: true})
		done := make(chan error, 1)
		go func() { done <- s.RunLeader() }()
		func() {
			defer func() {
				s.Stop()
				select {
				case err := <-done:
					require.NoError(t, err)
				case <-time.After(8 * time.Second):
					t.Fatal("leader did not stop")
				}
			}()
			select {
			case args := <-psync:
				require.Equal(t, []string{"r1", strconv.FormatInt(start+1, 10)}, args)
			case <-time.After(8 * time.Second):
				t.Fatal("missing PSYNC")
			}
			start += int64(frame.Len())
			require.Eventually(t, func() bool { return target.HGet(cp, "r1_offset") == strconv.FormatInt(start, 10) }, 5*time.Second, 10*time.Millisecond)
			value, err := target.Get("k")
			require.NoError(t, err)
			require.Equal(t, step.value, value)
			require.Equal(t, SyncerStateRun, s.State())
			require.Equal(t, []string{"r1", "r0"}, s.RunIds())
		}()
	}
}

func TestBisyncSnapshotRestartAfterKeyConflict(t *testing.T) {
	target := miniredis.RunT(t)
	target.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
		if strings.EqualFold(cmd, "info") && len(args) == 1 && args[0] == "keyspace" {
			p.WriteBulk("# Keyspace\r\ndb0:keys=3,expires=0\r\n")
			return true
		}
		return false
	})
	cfg := newReplyTestOutput().cfg
	cfg.Redis.Addresses = []string{target.Addr()}
	cfg.CheckpointName = checkpoint.BisyncCheckpointKeyPrefix + ":stream-test"
	cfg.BisyncEnabled = true
	cfg.ReplayMode = config.ReplayModeSync
	cfg.ReplayRdbParallel = 1
	cfg.KeyExists = "error"
	cfg.Stats.DisableLog = true
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := client.NewRedis(cfg.Redis)
	require.NoError(t, err)
	defer conn.Close()
	require.NoError(t, checkpoint.SetCheckpoint(conn, &checkpoint.CheckpointInfo{Key: cfg.CheckpointName, RunId: "r1", Offset: 50, BisyncGeneration: 2, BisyncRootRunID: "r1"}))
	require.NoError(t, target.Set("k", "old"))
	reader := outputTestRDBReader{payload: buildOutputTestRDBPayload(t, []byte{rdb.RdbTypeList, 1, 'k', 2, 1, 'a', 1, 'b', rdb.RdbFlagEOF})}
	for _, policy := range []string{"error", "replace"} {
		cfg.KeyExists = policy
		out := NewRedisOutput(cfg)
		sp, err := out.StartPoint(ctx, []string{"r1"})
		require.NoError(t, err)
		require.Equal(t, StartPoint{RunId: "r1", Offset: 50}, sp)
		err = out.SendRdb(ctx, reader)
		if policy == "error" {
			require.ErrorContains(t, err, "exist")
			v, err := target.Get("k")
			require.NoError(t, err)
			require.Equal(t, "old", v)
		} else {
			require.NoError(t, err)
			v, err := target.List("k")
			require.NoError(t, err)
			require.Equal(t, []string{"a", "b"}, v)
		}
	}
	root, _, err := checkpoint.GetCheckpoint(conn, cfg.CheckpointName, []string{"r1"})
	require.NoError(t, err)
	require.EqualValues(t, 3, root.BisyncGeneration)
	require.Equal(t, "r1", root.BisyncRootRunID)
	sp, err := NewRedisOutput(cfg).StartPoint(ctx, []string{"r1"})
	require.NoError(t, err)
	require.Equal(t, StartPoint{RunId: "r1", Offset: 1000}, sp)
}

func TestOrdinaryReplayResumesInCheckpointDatabase(t *testing.T) {
	for _, mode := range []config.ReplayMode{config.ReplayModeSync, config.ReplayModePipeline} {
		t.Run(string(mode), func(t *testing.T) {
			target := miniredis.RunT(t)
			db := target.DB(2)
			const cp = "resume:db"
			db.HSet(cp, "r1_runid", "r1", "r1_offset", "200")
			require.NoError(t, db.Set("counter", "7"))
			require.NoError(t, target.Set("counter", "99"))
			target.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
				if strings.EqualFold(cmd, "info") && len(args) == 1 && args[0] == "keyspace" {
					p.WriteBulk("# Keyspace\r\ndb0:keys=1,expires=0\r\ndb2:keys=2,expires=0\r\n")
					return true
				}
				return false
			})
			cfg := newReplyTestOutput().cfg
			cfg.Redis.Addresses = []string{target.Addr()}
			cfg.CheckpointName = cp
			cfg.CanTransaction = true
			cfg.EnableResumeFromBreakPoint = true
			cfg.ReplayMode = mode
			cfg.ReplayPipeline = mode == config.ReplayModePipeline
			cfg.Stats.DisableLog = true
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			out := NewRedisOutput(cfg)
			sp, err := out.StartPoint(ctx, []string{"r1"})
			require.NoError(t, err)
			require.Equal(t, StartPoint{RunId: "r1", DbId: 2, Offset: 200}, sp)
			var frame bytes.Buffer
			writeAofCommand(t, &frame, "INCRBY", "counter", "4")
			end := sp.Offset + int64(frame.Len())
			r, w := io.Pipe()
			defer r.Close()
			defer w.Close()
			done := make(chan error, 1)
			go func() { done <- out.SendAof(ctx, replayStreamReader{stream: bufio.NewReader(r), offset: sp.Offset}) }()
			_, err = w.Write(frame.Bytes())
			require.NoError(t, err)
			require.Eventually(t, func() bool { return db.HGet(cp, "r1_offset") == strconv.FormatInt(end, 10) }, 3*time.Second, 5*time.Millisecond)
			cancel()
			select {
			case err := <-done:
				require.ErrorIs(t, err, context.Canceled)
			case <-time.After(3 * time.Second):
				t.Fatal("sender did not stop")
			}
			v, err := db.Get("counter")
			require.NoError(t, err)
			require.Equal(t, "11", v)
			v, err = target.Get("counter")
			require.NoError(t, err)
			require.Equal(t, "99", v)
			// The initial SELECT can leave the previous boundary in DB 0.
			// Only DB 2 may claim the increment's end offset.
			require.Equal(t, strconv.FormatInt(end, 10), target.HGet(cp, "replay_confirmed:r1"))
			// DB 0 may contain only the writer fence for this input.
			if raw := target.HGet(cp, "r1_offset"); raw != "" {
				offset, err := strconv.ParseInt(raw, 10, 64)
				require.NoError(t, err)
				require.LessOrEqual(t, offset, sp.Offset)
			}
			restarted, err := NewRedisOutput(cfg).StartPoint(context.Background(), []string{"r1"})
			require.NoError(t, err)
			require.Equal(t, StartPoint{RunId: "r1", DbId: 2, Offset: end}, restarted)
		})
	}
}
