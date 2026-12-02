package syncer

import (
	"context"
	"fmt"
	"io"
	"strconv"
	"testing"
	"time"

	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/checkpoint"
	redisclient "github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	usync "github.com/mgtv-tech/redis-GunYu/pkg/sync"
	"github.com/stretchr/testify/require"
)

const (
	ordinaryReplayCheckpointKey = "test-ordinary-replay-checkpoint"
	rejectBusinessReply         = common.RedisError("ERR injected INCRBY rejection")
	rejectCheckpointReply       = common.RedisError("ERR injected offset HSET rejection")
)

type ordinaryReplayTarget struct {
	*fakeNamespaceRedis
	fault           error
	balance         int64
	list            []string
	businessWrites  []string
	trace           []string
	backwardOffsets []int64
	committed       chan struct{}
}

func (*ordinaryReplayTarget) RedisType() config.RedisType { return config.RedisTypeStandalone }

func (c *ordinaryReplayTarget) Do(cmd string, args ...interface{}) (interface{}, error) {
	if cmd == "info" && len(args) == 1 && args[0] == "keyspace" {
		return "# Keyspace\r\ndb0:keys=1,expires=0\r\n", nil
	}
	return c.fakeNamespaceRedis.Do(cmd, args...)
}

func (c *ordinaryReplayTarget) NewBatcher(bool) common.CmdBatcher {
	return &ordinaryReplayBatch{target: c}
}

type ordinaryReplayCommand struct {
	name string
	args []interface{}
}

type ordinaryReplayBatch struct {
	target    *ordinaryReplayTarget
	commands  []ordinaryReplayCommand
	replies   []interface{}
	dropReply bool
}

func (b *ordinaryReplayBatch) Put(cmd string, args ...interface{}) error {
	values := make([]string, len(args))
	for i, arg := range args {
		values[i] = fakeNamespaceStringArg(arg)
	}
	b.target.trace = append(b.target.trace, fmt.Sprintf("put %s %q", cmd, values))
	b.commands = append(b.commands, ordinaryReplayCommand{name: cmd, args: append([]interface{}(nil), args...)})
	return nil
}

func (b *ordinaryReplayBatch) Len() int { return len(b.commands) }

func (b *ordinaryReplayBatch) Exec() ([]interface{}, error) {
	b.target.trace = append(b.target.trace, "exec")
	if err := b.Dispatch(); err != nil {
		return nil, err
	}
	return b.Receive()
}

func (b *ordinaryReplayBatch) Dispatch() error {
	c := b.target
	c.trace = append(c.trace, "dispatch")
	for _, command := range b.commands {
		args := command.args
		switch command.name {
		case "incrby":
			if len(args) != 2 || fakeNamespaceStringArg(args[0]) != "balance" {
				return fmt.Errorf("unexpected INCRBY args: %v", args)
			}
			if c.fault == rejectBusinessReply {
				c.trace = append(c.trace, "target rejected INCRBY before applying")
				b.replies = append(b.replies, rejectBusinessReply)
				continue
			}
			delta, err := strconv.ParseInt(fakeNamespaceStringArg(args[1]), 10, 64)
			if err != nil {
				return err
			}
			c.balance += delta
			c.businessWrites = append(c.businessWrites, "incrby")
			c.trace = append(c.trace, fmt.Sprintf("target applied INCRBY: balance=%d", c.balance))
			b.replies = append(b.replies, c.balance)
			b.dropReply = c.fault == io.ErrUnexpectedEOF
		case "rpush":
			if len(args) != 2 || fakeNamespaceStringArg(args[0]) != "log" {
				return fmt.Errorf("unexpected RPUSH args: %v", args)
			}
			c.list = append(c.list, fakeNamespaceStringArg(args[1]))
			c.businessWrites = append(c.businessWrites, "rpush")
			c.trace = append(c.trace, fmt.Sprintf("target applied RPUSH: log=%q", c.list))
			b.replies = append(b.replies, int64(len(c.list)))
		case "hset":
			if len(args) < 3 || args[0] != ordinaryReplayCheckpointKey {
				return fmt.Errorf("unexpected checkpoint HSET args: %v", args)
			}
			var offset int64
			isOffset := args[1] == "r1_offset"
			if isOffset {
				var err error
				offset, err = strconv.ParseInt(fakeNamespaceStringArg(args[2]), 10, 64)
				if err != nil {
					return err
				}
				if offset < 100 {
					c.backwardOffsets = append(c.backwardOffsets, offset)
				}
				if offset == 120 && c.fault == rejectCheckpointReply {
					c.trace = append(c.trace, fmt.Sprintf("target rejected HSET offset=%d", offset))
					b.replies = append(b.replies, rejectCheckpointReply)
					continue
				}
			}
			reply, err := c.Do("hset", args...)
			if err != nil {
				return err
			}
			b.replies = append(b.replies, reply)
			if isOffset {
				c.trace = append(c.trace, fmt.Sprintf("target persisted offset=%d", offset))
				if offset == 130 {
					select {
					case c.committed <- struct{}{}:
					default:
					}
				}
			}
		default:
			return fmt.Errorf("unexpected ordinary replay command %q", command.name)
		}
	}
	return nil
}

func (b *ordinaryReplayBatch) Receive() ([]interface{}, error) {
	if b.dropReply {
		b.target.trace = append(b.target.trace, "receive: connection lost after target applied INCRBY")
		return nil, io.ErrUnexpectedEOF
	}
	err := common.CheckRepliesError(b.replies)
	b.target.trace = append(b.target.trace, fmt.Sprintf("receive: %v", err))
	return b.replies, err
}

func TestOrdinaryReplayCheckpointFailureWindows(t *testing.T) {
	for _, tc := range []struct {
		name        string
		fault       error
		wantBalance int64
		wantList    []string
		wantWrites  []string
		wantOffset  int64
	}{
		{name: "all_succeeded", wantBalance: 7, wantList: []string{"seen"}, wantWrites: []string{"incrby", "rpush"}, wantOffset: 130},
		{name: "business_rejected", fault: rejectBusinessReply, wantOffset: 100},
		{name: "checkpoint_write_rejected", fault: rejectCheckpointReply, wantBalance: 7, wantWrites: []string{"incrby"}, wantOffset: 100},
		{name: "applied_business_reply_lost", fault: io.ErrUnexpectedEOF, wantBalance: 7, wantWrites: []string{"incrby"}, wantOffset: 100},
	} {
		t.Run(tc.name, func(t *testing.T) {
			target := &ordinaryReplayTarget{
				fakeNamespaceRedis: newFakeNamespaceRedis(),
				fault:              tc.fault,
				committed:          make(chan struct{}, 1),
			}
			require.NoError(t, checkpoint.SetCheckpoint(target, &checkpoint.CheckpointInfo{
				Key: ordinaryReplayCheckpointKey, RunId: "r1", Offset: 100, Version: config.Version,
			}))
			cfg := newReplyTestOutput().cfg
			cfg.InputName = t.Name()
			cfg.CheckpointName = ordinaryReplayCheckpointKey
			cfg.EnableResumeFromBreakPoint = true
			cfg.UpdateCheckpointTicker = 20 * time.Millisecond
			newOutput := func() *RedisOutput {
				out := NewRedisOutput(cfg)
				out.newRedisConn = func(context.Context) (redisclient.Redis, error) { return target, nil }
				return out
			}
			out := newOutput()
			ids := []string{"r1"}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			start, err := out.StartPoint(ctx, ids)
			require.NoError(t, err)
			require.Equal(t, StartPoint{DbId: 0, RunId: "r1", Offset: 100}, start)

			sendBuf := make(chan cmdExecution, 2)
			sendBuf <- cmdExecution{Cmd: "incrby", Args: []interface{}{[]byte("balance"), []byte("7")}, Offset: 120}
			// Keep the next command pending at the source for the offset-write
			// fault, so it isolates the window immediately after INCRBY.
			if tc.fault != rejectCheckpointReply {
				sendBuf <- cmdExecution{Cmd: "rpush", Args: []interface{}{[]byte("log"), []byte("seen")}, Offset: 130}
			}
			wait := usync.NewWaitCloser(nil)
			defer wait.Close(nil)
			done := make(chan error, 1)
			go func() {
				// Ordinary non-transactional, non-pipeline replay. Writes and
				// acknowledgements can complete before a separate offset write.
				done <- out.sendCmdsBatch(wait, target, "r1", -1, sendBuf, false, false)
			}()

			if tc.fault == nil {
				select {
				case <-target.committed:
					wait.Close(nil)
				case err := <-done:
					t.Fatalf("sender exited before persisting offset 130: %v\ntrace: %v", err, target.trace)
				case <-ctx.Done():
					t.Error("timed out waiting for offset 130 to persist")
					wait.Close(nil)
				}
			}
			select {
			case err = <-done:
			case <-time.After(3 * time.Second):
				t.Fatal("sender did not exit")
			}
			persisted := target.hashes[ordinaryReplayCheckpointKey]["r1_offset"]
			restarted, restartErr := newOutput().StartPoint(ctx, ids)
			t.Logf("initial=%+v fault=%v sender error=%v balance=%d log=%q persisted=%s restarted=%+v restart error=%v",
				start, tc.fault, err, target.balance, target.list, persisted, restarted, restartErr)
			t.Logf("trace: %v", target.trace)
			if len(target.backwardOffsets) > 0 {
				t.Logf("offset write attempts below initial offset 100: %v", target.backwardOffsets)
			}
			if tc.fault == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, tc.fault)
			}
			require.Equal(t, tc.wantBalance, target.balance)
			require.Equal(t, tc.wantList, target.list)
			require.Equal(t, tc.wantWrites, target.businessWrites)
			require.Equal(t, strconv.FormatInt(tc.wantOffset, 10), persisted)
			require.NoError(t, restartErr)
			require.Equal(t, StartPoint{DbId: 0, RunId: "r1", Offset: tc.wantOffset}, restarted)
		})
	}
}

// A stale resume offset, an unverifiable cluster slot or a failed metadata
// operation must never let the caller acknowledge the next business batch.
type checkpointReplyTarget struct {
	fakeReplyRedis
	kind            config.RedisType
	reserve, finish interface{}
	publishAttempts int
}

func (c *checkpointReplyTarget) RedisType() config.RedisType { return c.kind }
func (c *checkpointReplyTarget) Do(cmd string, args ...interface{}) (interface{}, error) {
	if cmd == "eval" {
		switch args[0] {
		case reserveOrdinary:
			return c.reserve, nil
		case finishOrdinaryDB, finishReplay:
			c.publishAttempts++
			return c.finish, nil
		}
	}
	return nil, fmt.Errorf("unexpected command %s", cmd)
}

type unresolvedSlotBatch struct{ fakeReplyBatcher }

func (*unresolvedSlotBatch) TransactionSlot() (uint16, bool) { return 0, false }

func TestOrdinaryReplayRejectsUnconfirmedOffsets(t *testing.T) {
	write := []cmdExecution{{Cmd: "incr", Args: []interface{}{[]byte("counter")}}}
	for _, tc := range []struct {
		name    string
		target  checkpointReplyTarget
		cmds    []cmdExecution
		end     int64
		want    string
		publish int
	}{
		{"no transaction", checkpointReplyTarget{}, write, 11, "batcher unavailable", 0},
		{"stale offset", checkpointReplyTarget{fakeReplyRedis: fakeReplyRedis{batcher: &fakeReplyBatcher{}}}, write, 10, "does not follow", 0},
		{"unverified node", checkpointReplyTarget{kind: config.RedisTypeCluster, fakeReplyRedis: fakeReplyRedis{batcher: &fakeReplyBatcher{}}}, write, 11, "cannot verify", 0},
		{"unknown slot", checkpointReplyTarget{kind: config.RedisTypeCluster, fakeReplyRedis: fakeReplyRedis{batcher: &unresolvedSlotBatch{}}}, write, 11, "no business slot", 0},
		{"watch unsupported", checkpointReplyTarget{fakeReplyRedis: fakeReplyRedis{batcher: &fakeReplyBatcher{}}}, write, 11, "watch", 0},
		{"reservation refused", checkpointReplyTarget{reserve: int64(0), fakeReplyRedis: fakeReplyRedis{batcher: &fakeReplyBatcher{}}}, nil, 11, "reservation reply", 0},
		{"lost before publish", checkpointReplyTarget{reserve: int64(1), finish: int64(0), fakeReplyRedis: fakeReplyRedis{batcher: &fakeReplyBatcher{}}}, nil, 11, "missing reservation", 1},
		{"lost cluster reservation", checkpointReplyTarget{kind: config.RedisTypeCluster, reserve: int64(1), finish: int64(0), fakeReplyRedis: fakeReplyRedis{batcher: &fakeReplyBatcher{}}}, nil, 11, "missing reservation", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cp := checkpoint.CheckpointInfo{Key: "checkpoint", RunId: "r", Offset: 10}
			db, err := confirmedOrdinaryBatch(&tc.target, cp, tc.cmds, 0, 10, tc.end)
			require.ErrorContains(t, err, tc.want)
			require.Zero(t, db)
			require.Equal(t, tc.publish, tc.target.publishAttempts)
		})
	}
}
