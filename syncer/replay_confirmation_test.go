package syncer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"testing"

	"github.com/alicebob/miniredis/v2"
	mini "github.com/alicebob/miniredis/v2/server"
	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/checkpoint"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	"github.com/stretchr/testify/require"
)

// The fault wraps a real client. A lost reply takes effect after the server
// has executed the operation, so business values remain observable on restart.
type faultReplayConn struct {
	client.Redis
	fault string
}

func (c faultReplayConn) Do(cmd string, args ...interface{}) (interface{}, error) {
	if cmd == "eval" && (args[0] == finishReplay || args[0] == finishOrdinaryDB) && c.fault == "before_publication" {
		return nil, io.ErrUnexpectedEOF
	}
	reply, err := c.Redis.Do(cmd, args...)
	if err == nil && cmd == "eval" && (args[0] == finishReplay || args[0] == finishOrdinaryDB) && c.fault == "after_publication" {
		return nil, io.ErrUnexpectedEOF
	}
	return reply, err
}
func (c faultReplayConn) NewTxnBatcher() common.CmdBatcher {
	return faultReplayBatch{c.Redis.NewTxnBatcher(), c.fault}
}

type faultReplayBatch struct {
	common.CmdBatcher
	fault string
}

func (b faultReplayBatch) WatchHashField(w common.HashFieldWatch) error { return w.Bind(b.CmdBatcher) }

func (b faultReplayBatch) Dispatch() error {
	if b.fault == "before_dispatch" {
		return io.ErrUnexpectedEOF
	}
	return b.CmdBatcher.Dispatch()
}
func (b faultReplayBatch) Receive() ([]interface{}, error) {
	replies, err := b.CmdBatcher.Receive()
	if err == nil && b.fault == "after_exec" {
		return nil, io.ErrUnexpectedEOF
	}
	return replies, err
}
func (b faultReplayBatch) Exec() ([]interface{}, error) {
	if err := b.Dispatch(); err != nil {
		return nil, err
	}
	return b.Receive()
}

func confirmationRedis(t *testing.T) *miniredis.Miniredis {
	s := miniredis.RunT(t)
	// miniredis does not implement INFO KEYSPACE. Both DBs used by these
	// tests are valid candidates for the production checkpoint scanner.
	s.Server().SetPreHook(func(p *mini.Peer, cmd string, args ...string) bool {
		if strings.EqualFold(cmd, "INFO") && len(args) == 1 && args[0] == "keyspace" {
			p.WriteBulk("# Keyspace\r\ndb0:keys=1,expires=0\r\ndb2:keys=1,expires=0\r\n")
			return true
		}
		return false
	})
	return s
}

func TestReplayConfirmationFailureWindows(t *testing.T) {
	for _, mode := range []string{"ordinary", "sync", "pipeline", "parallel"} {
		for _, fault := range []string{"before_dispatch", "after_exec", "before_publication", "after_publication", "partial_exec"} {
			t.Run(mode+"/"+fault, func(t *testing.T) {
				server := confirmationRedis(t)
				cfg := newReplyTestOutput().cfg
				cfg.EnableResumeFromBreakPoint = true
				cfg.CanTransaction = true
				cfg.Redis.Addresses = []string{server.Addr()}
				cfg.BisyncEnabled = mode != "ordinary"
				if cfg.BisyncEnabled {
					cfg.ReplayMode = config.ReplayMode(mode)
					cfg.CheckpointName = checkpoint.BisyncCheckpointKeyPrefix + ":window"
				}
				ro := NewRedisOutput(cfg)
				c, err := ro.NewRedisConn(context.Background())
				require.NoError(t, err)
				defer c.Close()
				const run = "r"
				cp := checkpoint.CheckpointInfo{Key: cfg.CheckpointName, RunId: run, Offset: 1000, Version: config.Version}
				require.NoError(t, checkpoint.SetCheckpoint(c, &cp))
				require.NoError(t, server.Set("bad", "text"))
				cmds := []bisyncAofCommand{{Cmd: "incrby", Args: [][]byte{[]byte("count"), []byte("1")}}}
				if fault == "partial_exec" {
					cmds = append(cmds, bisyncAofCommand{Cmd: "incrby", Args: [][]byte{[]byte("bad"), []byte("7")}}, bisyncAofCommand{Cmd: "rpush", Args: [][]byte{[]byte("list"), []byte("token")}})
				}
				conn := faultReplayConn{c, fault}
				if cfg.BisyncEnabled {
					unit, e := buildBisyncReplayUnitWithMode(1, 1000, 1095, true, nil, cmds, ro.bisyncSlotMode())
					require.NoError(t, e)
					_, err = ro.execBisyncUnit(conn, run, unit, !cfg.ReplayMode.UsesFrontier())
				} else {
					var q []cmdExecution
					for _, cmd := range cmds {
						q = append(q, cmdExecution{Cmd: cmd.Cmd, Args: bisyncArgsToInterfaces(cmd.Args)})
					}
					_, err = confirmedOrdinaryBatch(conn, cp, q, 0, 1000, 1095)
				}
				require.Error(t, err)
				fresh := NewRedisOutput(cfg)
				sp, restartErr := fresh.StartPoint(context.Background(), []string{run})
				if fault == "after_publication" {
					require.NoError(t, restartErr)
					require.EqualValues(t, 1095, sp.Offset)
				} else {
					require.ErrorContains(t, restartErr, "unconfirmed replay")
					require.Equal(t, "1000", server.HGet(cp.Key, cp.OffsetKey()))
				}
				if fault == "partial_exec" {
					require.ErrorContains(t, restartErr, "replies=ok,error,ok")
					list, e := server.List("list")
					require.NoError(t, e)
					require.Equal(t, []string{"token"}, list)
				}
				if fault == "before_dispatch" {
					require.False(t, server.Exists("count"))
				} else {
					v, e := server.Get("count")
					require.NoError(t, e)
					require.Equal(t, "1", v)
				}
				v, e := server.Get("bad")
				require.NoError(t, e)
				require.Equal(t, "text", v)
			})
		}
	}
}

func TestOrdinaryRejectedIncrementRestartsInSelectedDB(t *testing.T) {
	for _, db := range []int{0, 2} {
		t.Run(strconv.Itoa(db), func(t *testing.T) {
			server := confirmationRedis(t)
			cfg := newReplyTestOutput().cfg
			cfg.EnableResumeFromBreakPoint = true
			cfg.CanTransaction = true
			cfg.Redis.Addresses = []string{server.Addr()}
			c, err := client.NewRedis(cfg.Redis)
			require.NoError(t, err)
			defer c.Close()
			_, err = c.Do("SELECT", db)
			require.NoError(t, err)
			cp := checkpoint.CheckpointInfo{Key: cfg.CheckpointName, RunId: "r", Version: config.Version, Offset: 1000}
			require.NoError(t, checkpoint.SetCheckpoint(c, &cp))
			require.NoError(t, server.DB(db).Set("balance", "text"))
			cmds := []cmdExecution{{Cmd: "incrby", Args: []interface{}{[]byte("balance"), []byte("7")}, Db: db}}
			_, err = confirmedOrdinaryBatch(c, cp, cmds, db, 1000, 1095)
			require.ErrorContains(t, err, "integer")
			start, err := NewRedisOutput(cfg).StartPoint(context.Background(), []string{"r"})
			require.NoError(t, err)
			require.Equal(t, StartPoint{DbId: db, RunId: "r", Offset: 1000}, start)
			require.NoError(t, server.DB(db).Set("balance", "10"))
			_, err = confirmedOrdinaryBatch(c, cp, cmds, db, start.Offset, 1095)
			require.NoError(t, err)
			start, err = NewRedisOutput(cfg).StartPoint(context.Background(), []string{"r"})
			require.NoError(t, err)
			require.Equal(t, StartPoint{DbId: db, RunId: "r", Offset: 1095}, start)
			v, err := server.DB(db).Get("balance")
			require.NoError(t, err)
			require.Equal(t, "17", v)
			for _, key := range server.DB(db).Keys() {
				require.NotContains(t, key, "redis-gunyu-bisync:")
			}
		})
	}
}

func TestConfirmedJournalSurvivesRejectedEarlierSlot(t *testing.T) {
	for _, mode := range []config.ReplayMode{config.ReplayModeParallel, config.ReplayModePipeline} {
		t.Run(string(mode), func(t *testing.T) {
			server := confirmationRedis(t)
			cfg := newReplyTestOutput().cfg
			cfg.Redis.Addresses = []string{server.Addr()}
			cfg.CheckpointName = checkpoint.BisyncCheckpointKeyPrefix + ":gap"
			cfg.BisyncEnabled = true
			cfg.ReplayMode = mode
			ro := NewRedisOutput(cfg)
			c, err := ro.NewRedisConn(context.Background())
			require.NoError(t, err)
			defer c.Close()
			cp := checkpoint.CheckpointInfo{Key: cfg.CheckpointName, RunId: "r", Offset: 1000, Version: config.Version}
			require.NoError(t, checkpoint.SetCheckpoint(c, &cp))
			build := func(seq int64, key string) *bisyncReplayUnit {
				u, e := buildBisyncReplayUnit(seq, 990+10*seq, 1000+10*seq, false, []bisyncAofCommand{{Cmd: "incrby", Args: [][]byte{[]byte(key), []byte("1")}}})
				require.NoError(t, e)
				return u
			}
			early, late := build(1, "{early}:count"), build(2, "{late}:count")
			require.NotEqual(t, early.Slot, late.Slot)
			require.NoError(t, server.Set("{early}:count", "text"))
			coord := newBisyncFrontierCoordinator(c, checkpoint.BisyncFrontierKey(cp.Key), cp.Key, "test", 0, 1000, cp.RunId)
			record, err := ro.execBisyncUnit(c, cp.RunId, late, false)
			require.NoError(t, err)
			require.NoError(t, coord.onCommitted(record))
			_, err = ro.execBisyncUnit(c, cp.RunId, early, false)
			require.ErrorContains(t, err, "integer")
			slots := []uint16{early.Slot, late.Slot}
			recoverPrefix := func() (*checkpoint.BisyncFrontierSnapshot, map[int64]*checkpoint.BisyncCommitRecord) {
				f, _, later, e := checkpoint.LoadBisyncReplayFrontier(c, cp.Key, slots, []string{"r"}, &cp)
				require.NoError(t, e)
				return f, later
			}
			frontier, later := recoverPrefix()
			require.EqualValues(t, 0, frontier.UnitSeq)
			require.EqualValues(t, 1000, frontier.Offset)
			require.Len(t, later, 1)
			require.False(t, server.Exists(checkpoint.BisyncGCFrontierKey(cp.Key, late.SlotTag)))
			_, err = (&syncer{}).loadBisyncMigrationSeed(c, cp.Key, []string{"r"}, checkpoint.BisyncModeParallel, slots)
			require.True(t, errors.Is(err, checkpoint.ErrBisyncJournalGap))
			fresh := NewRedisOutput(cfg)
			fresh.setBisyncLater(later)
			conflict := build(1, "{late}:count")
			_, e := fresh.execBisyncUnit(c, cp.RunId, conflict, false)
			require.ErrorIs(t, e, checkpoint.ErrBisyncJournalGap)
			require.NoError(t, server.Set("{early}:count", "10"))
			for _, unit := range []*bisyncReplayUnit{early, late} {
				_, e := fresh.execBisyncUnit(c, cp.RunId, unit, false)
				require.NoError(t, e)
			}
			frontier, later = recoverPrefix()
			require.EqualValues(t, 2, frontier.UnitSeq)
			require.EqualValues(t, 1020, frontier.Offset)
			require.Empty(t, later)
			for k, want := range map[string]string{"{early}:count": "11", "{late}:count": "1"} {
				got, e := server.Get(k)
				require.NoError(t, e)
				require.Equal(t, want, got, fmt.Sprint(mode, k))
			}
		})
	}
}
