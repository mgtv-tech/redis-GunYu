package syncer

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"strconv"
	"testing"
	"time"

	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/checkpoint"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	usync "github.com/mgtv-tech/redis-GunYu/pkg/sync"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func migrationOutputConfig(t *testing.T) RedisOutputConfig {
	cfg := newReplyTestOutput().cfg
	cfg.Redis.Addresses = []string{confirmationRedis(t).Addr()}
	cfg.BisyncEnabled = false
	cfg.EnableResumeFromBreakPoint = true
	cfg.CanTransaction = true
	cfg.Stats.DisableLog = true
	cfg.BatchCmdCount = 1
	return cfg
}

type migrationStreamReader struct {
	replayStreamReader
	run string
}

func (r migrationStreamReader) RunId() string { return r.run }

func sendOrdinaryFrameAfterMigration(t *testing.T, out *RedisOutput, c client.Redis, sp StartPoint, frame []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	r, w := io.Pipe()
	defer r.Close()
	defer w.Close()
	done := make(chan error, 1)
	go func() {
		done <- out.SendAof(ctx, migrationStreamReader{replayStreamReader: replayStreamReader{stream: bufio.NewReader(r), offset: sp.Offset}, run: sp.RunId})
	}()
	_, err := w.Write(frame)
	require.NoError(t, err)
	// This mark lives in DB0 whether the write went to the correct or the wrong DB.
	require.NoError(t, redis.SelectDB(c, 0))
	end := strconv.FormatInt(sp.Offset+int64(len(frame)), 10)
	require.Eventually(t, func() bool {
		seen, err := redis.HGet(c, out.cfg.CheckpointName, "replay_confirmed:"+sp.RunId)
		return err == nil && seen == end
	}, 3*time.Second, 5*time.Millisecond)
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(3 * time.Second):
		t.Fatal("ordinary sender did not stop")
	}
}

func TestBisyncToOrdinaryKeepsAppliedIncrement(t *testing.T) {
	for _, mode := range []config.ReplayMode{config.ReplayModeSync, config.ReplayModePipeline, config.ReplayModeParallel} {
		t.Run(string(mode), func(t *testing.T) {
			cfg := migrationOutputConfig(t)
			name, err := checkpoint.NewBisyncCheckpointName()
			require.NoError(t, err)
			run := "history-" + name
			counter := "balance:" + name
			ordinaryName := config.CheckpointKey + ":migration:" + name
			cfg.BisyncEnabled, cfg.ReplayMode, cfg.CheckpointName = true, mode, name
			bi := NewRedisOutput(cfg)
			ctx := context.Background()
			c, err := bi.NewRedisConn(ctx)
			require.NoError(t, err)
			defer c.Close()
			require.NoError(t, checkpoint.SetCheckpointHash(c, run, name))
			require.NoError(t, checkpoint.SaveBisyncNamespaceMode(c, name, checkpoint.BisyncModeFromReplayMode(mode)))
			require.NoError(t, bi.setRdbCheckpoint(ctx, run, 1000, config.Version))
			var frame bytes.Buffer
			writeAofCommand(t, &frame, "INCRBY", counter, "7")
			const start = 1000
			end := int64(start + frame.Len())
			unit, err := buildBisyncReplayUnitWithMode(1, start, end, false, nil, []bisyncAofCommand{{Cmd: "incrby", Args: [][]byte{[]byte(counter), []byte("7")}}}, bi.bisyncSlotMode())
			require.NoError(t, err)
			q := make(chan *bisyncReplayUnit, 1)
			q <- unit
			close(q)
			wait := usync.NewWaitCloser(nil)
			defer wait.Close(nil)
			switch mode {
			case config.ReplayModeSync:
				err = bi.sendBisyncSync(wait, run, q)
			case config.ReplayModePipeline:
				err = bi.sendBisyncPipeline(wait, run, q)
			case config.ReplayModeParallel:
				err = bi.sendBisyncParallel(wait, run, q)
			}
			require.NoError(t, err)
			before, err := NewRedisOutput(cfg).StartPoint(ctx, []string{run})
			require.NoError(t, err)
			require.Equal(t, end, before.Offset)
			v, err := common.String(c.Do("GET", counter))
			require.NoError(t, err)
			require.Equal(t, "7", v)

			cfg.BisyncEnabled, cfg.ReplayMode, cfg.CheckpointName = false, config.ReplayModeSync, ordinaryName
			require.NoError(t, checkpoint.UpdateCheckpoint(c, ordinaryName, []string{run}))
			out := NewRedisOutput(cfg)
			sp, err := out.StartPoint(ctx, []string{run})
			require.NoError(t, err)
			switch sp.Offset {
			case start:
				sendOrdinaryFrameAfterMigration(t, out, c, sp, frame.Bytes())
			case end:
				// No source bytes to replay.
			default:
				t.Fatalf("resume offset %d is neither source frame boundary (%d, %d)", sp.Offset, start, end)
			}
			v, err = common.String(c.Do("GET", counter))
			require.NoError(t, err)
			t.Logf("bisync=%d ordinary=%d before=7 after=%s", before.Offset, sp.Offset, v)
			assert.Equal(t, before.Offset, sp.Offset)
			assert.Equal(t, "7", v, "transition must not reapply an acknowledged increment")
		})
	}
}

func TestOrdinaryRunIDRotationPreservesSelectedDB(t *testing.T) {
	cfg := migrationOutputConfig(t)
	c, err := client.NewRedis(cfg.Redis)
	require.NoError(t, err)
	defer c.Close()
	ctx := context.Background()
	const id = "history"

	oldRun, newRun := "old-"+id, "new-"+id
	cfg.CheckpointName = config.CheckpointKey
	cp := checkpoint.CheckpointInfo{Key: cfg.CheckpointName, RunId: oldRun, Version: config.Version, Offset: 200}
	counter := "db-counter:" + id
	require.NoError(t, redis.SelectDB(c, 0))
	_, err = c.Do("SET", counter, "99")
	require.NoError(t, err)
	require.NoError(t, redis.SelectDB(c, 2))
	_, err = c.Do("SET", counter, "7")
	require.NoError(t, err)
	require.NoError(t, checkpoint.SetCheckpoint(c, &cp))
	require.NoError(t, checkpoint.SetCheckpointHash(c, oldRun, cp.Key))
	source := NewRedisOutput(cfg)
	old, err := source.StartPoint(ctx, []string{oldRun})
	require.NoError(t, err)
	require.Equal(t, StartPoint{DbId: 2, RunId: oldRun, Offset: 200}, old)
	require.NoError(t, checkpoint.UpdateCheckpoint(c, cp.Key, []string{newRun, oldRun}))
	out := NewRedisOutput(cfg)
	next, err := out.StartPoint(ctx, []string{newRun, oldRun})
	require.NoError(t, err)
	require.Equal(t, newRun, next.RunId)
	require.EqualValues(t, 200, next.Offset)
	var frame bytes.Buffer
	writeAofCommand(t, &frame, "INCRBY", counter, "4")
	sendOrdinaryFrameAfterMigration(t, out, c, next, frame.Bytes())
	require.NoError(t, redis.SelectDB(c, 0))
	db0, err := common.String(c.Do("GET", counter))
	require.NoError(t, err)
	require.NoError(t, redis.SelectDB(c, 2))
	db2, err := common.String(c.Do("GET", counter))
	require.NoError(t, err)
	t.Logf("oldDB=%d newDB=%d offset=%d DB0=%s DB2=%s", old.DbId, next.DbId, next.Offset, db0, db2)
	assert.Equal(t, 2, next.DbId)
	assert.Equal(t, "99", db0)
	assert.Equal(t, "11", db2)
}
