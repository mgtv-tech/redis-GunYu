package common_test

import (
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/proto"
	"github.com/stretchr/testify/require"
)

// Feed complete RESP frames to the real protocol reader and record exactly
// which commands the client sent for each server response.
type replayWire struct {
	common.TxnWire
	sent      []string
	discarded bool
}

func newReplayWire(replies string) *replayWire {
	rd := proto.NewReader(strings.NewReader(replies), 4096)
	w := &replayWire{}
	w.Reader = rd.BufioReader()
	w.Receive = func() (interface{}, error) {
		v, err := rd.ReadReply()
		var re proto.RedisError
		if errors.As(err, &re) {
			return common.RedisError(re), nil
		}
		return v, err
	}
	w.Send = func(cmd string, _ ...interface{}) error { w.sent = append(w.sent, cmd); return nil }
	w.Flush = func() error { return nil }
	w.Discard = func() { w.discarded = true }
	return w
}

const okFrame = "+OK\r\n"
const fieldFrame = "$7\r\nattempt\r\n"
const queuedFrame = "+QUEUED\r\n"
const preflight = okFrame + fieldFrame + okFrame
const execSuccess = queuedFrame + "*1\r\n:7\r\n"

func execWatch(w *replayWire) ([]interface{}, error) {
	return (common.HashFieldWatch{Key: "g", Field: "p", Value: "attempt"}).Exec(w.TxnWire, []string{"INCRBY"}, [][]interface{}{{"key", 7}}, false)
}

func TestWatchedTransactionProtocolBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name, frames, err string
		notRun, discard   bool
		action            string
	}{
		{"accepted", preflight + execSuccess, "", false, false, "INCRBY"},
		{"missing", okFrame + "$-1\r\n" + okFrame + okFrame, "reservation changed", true, false, "DISCARD"},
		{"other_attempt", okFrame + "+other\r\n" + okFrame + okFrame, "reservation changed", true, false, "DISCARD"},
		{"watch_acl", "-NOPERM WATCH\r\n" + fieldFrame + okFrame + okFrame, "NOPERM WATCH", true, false, "DISCARD"},
		{"hget_acl", okFrame + "-NOPERM HGET\r\n" + okFrame + okFrame, "NOPERM HGET", true, false, "DISCARD"},
		{"multi_acl", okFrame + fieldFrame + "-NOPERM MULTI\r\n" + okFrame, "NOPERM MULTI", true, false, "UNWATCH"},
		{"discard_acl", okFrame + "$-1\r\n" + okFrame + "-NOPERM DISCARD\r\n", "NOPERM DISCARD", true, true, "DISCARD"},
		{"lost_unwatch", okFrame + fieldFrame + "-NOPERM MULTI\r\n", "EOF", true, true, "UNWATCH"},
		{"lost_preflight", okFrame, "EOF", true, true, "WATCH"},
		{"lost_exec", preflight + queuedFrame, "EOF", false, true, "INCRBY"},
		{"null_bulk_exec", preflight + queuedFrame + "$-1\r\n", "unexpected EXEC", false, true, "INCRBY"},
		{"truncated_null_exec", preflight + queuedFrame + "*-", "EOF", false, true, "INCRBY"},
		{"wrong_queue_and_null", preflight + "+OK\r\n*-1\r\n", "QUEUED", false, true, "INCRBY"},
		{"exec_acl", preflight + queuedFrame + "-NOPERM EXEC\r\n", "NOPERM EXEC", false, true, "INCRBY"},
		{"queue_rejected", preflight + "-NOPERM INCRBY\r\n-EXECABORT Transaction discarded\r\n", "NOPERM INCRBY", false, false, "INCRBY"},
		{"redirect_at_exec", preflight + queuedFrame + "-MOVED 0 node:1\r\n", "MOVED", true, true, "INCRBY"},
		{"redirect_at_queue", preflight + "-ASK 0 node:1\r\n-EXECABORT Transaction discarded\r\n", "ASK", true, false, "INCRBY"},
		{"redirect_inside_exec", preflight + queuedFrame + "*1\r\n-MOVED 0 node:1\r\n", "MOVED", false, false, "INCRBY"},
		{"inner_error", preflight + queuedFrame + "*1\r\n-WRONGTYPE invalid key\r\n", "WRONGTYPE", false, false, "INCRBY"},
		{"malformed_array", preflight + queuedFrame + "*1\r\n!invalid\r\n", "", false, true, "INCRBY"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wire := newReplayWire(tc.frames)
			replies, err := execWatch(wire)
			if tc.name == "accepted" {
				require.NoError(t, err)
				require.NoError(t, common.CheckTxnRepliesError(replies, 1))
			} else {
				require.Error(t, err)
				require.ErrorContains(t, err, tc.err)
			}
			require.Equal(t, tc.discard, wire.discarded)
			require.Equal(t, tc.notRun, errors.Is(err, common.ErrTxnNotExecuted))
			require.Contains(t, wire.sent, tc.action)
			if tc.action != "INCRBY" {
				require.NotContains(t, wire.sent, "INCRBY")
			}
			require.Equal(t, 1, countCommand(wire.sent, "WATCH"))
		})
	}
}

func countCommand(cmds []string, cmd string) int {
	n := 0
	for _, c := range cmds {
		if c == cmd {
			n++
		}
	}
	return n
}

func TestWatchedTransactionConflictsAndTransport(t *testing.T) {
	const aborted = preflight + queuedFrame + "*-1\r\n"
	t.Run("retry", func(t *testing.T) {
		w := newReplayWire(aborted + preflight + execSuccess)
		r, err := execWatch(w)
		require.NoError(t, err)
		require.NoError(t, common.CheckTxnRepliesError(r, 1))
		require.Equal(t, 2, countCommand(w.sent, "HGET"))
	})
	t.Run("bounded", func(t *testing.T) {
		w := newReplayWire(strings.Repeat(aborted, 16))
		_, err := execWatch(w)
		require.ErrorIs(t, err, common.ErrTxnNotExecuted)
		require.Equal(t, 16, countCommand(w.sent, "EXEC"))
	})
	t.Run("select", func(t *testing.T) {
		w := newReplayWire(okFrame + okFrame + fieldFrame + okFrame + okFrame + execSuccess)
		r, err := (common.HashFieldWatch{Key: "g", Field: "p", Value: "attempt", BusinessDB: 2}).Exec(w.TxnWire, []string{"INCRBY"}, [][]interface{}{{"x", 7}}, false)
		require.NoError(t, err)
		require.NoError(t, common.CheckTxnRepliesError(r, 1))
		require.Equal(t, []string{"SELECT", "WATCH", "HGET", "SELECT", "MULTI", "INCRBY", "EXEC"}, w.sent)
	})
	t.Run("importer", func(t *testing.T) {
		w := newReplayWire(okFrame + okFrame + okFrame + fieldFrame + okFrame + okFrame + execSuccess)
		_, err := (common.HashFieldWatch{Key: "g", Field: "p", Value: "attempt"}).Exec(w.TxnWire, []string{"INCRBY"}, [][]interface{}{{"x", 7}}, true)
		require.NoError(t, err)
		require.Equal(t, []string{"ASKING", "WATCH", "ASKING", "HGET", "ASKING", "MULTI", "INCRBY", "EXEC"}, w.sent)
	})
	for _, stage := range []string{"WATCH", "INCRBY", "flush_preflight", "flush_exec"} {
		t.Run(stage, func(t *testing.T) {
			w := newReplayWire(preflight + execSuccess)
			send := w.Send
			w.Send = func(cmd string, args ...interface{}) error {
				if cmd == stage {
					return io.ErrClosedPipe
				}
				return send(cmd, args...)
			}
			n := 0
			w.Flush = func() error {
				n++
				if stage == "flush_preflight" && n == 1 || stage == "flush_exec" && n == 2 {
					return io.ErrClosedPipe
				}
				return nil
			}
			_, err := execWatch(w)
			require.ErrorIs(t, err, io.ErrClosedPipe)
			require.Equal(t, stage == "WATCH" || stage == "flush_preflight", errors.Is(err, common.ErrTxnNotExecuted))
			require.True(t, w.discarded)
		})
	}
}

type watchBinding struct {
	common.CmdBatcher
	got common.HashFieldWatch
}

func (b *watchBinding) WatchHashField(w common.HashFieldWatch) error { b.got = w; return nil }

func TestWatchBindingRequiresNativeSupport(t *testing.T) {
	w := common.HashFieldWatch{Key: "g", Field: "p", Value: "mine"}
	b := &watchBinding{}
	require.NoError(t, w.Bind(b))
	require.Equal(t, w, b.got)
	require.ErrorContains(t, w.Bind(nil), "cannot watch")
}
