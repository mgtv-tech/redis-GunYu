package conn

import (
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	"github.com/stretchr/testify/require"
)

func TestWatchedTxnPreservesUnreadReply(t *testing.T) {
	s := miniredis.RunT(t)
	c, err := NewRedisConn(config.RedisConfig{Addresses: []string{s.Addr()}})
	require.NoError(t, err)
	defer c.Close()
	_, err = c.Do("HSET", "guard", "pending", "attempt")
	require.NoError(t, err)
	require.NoError(t, c.SendAndFlush("PING"))
	b := c.NewTxnBatcher()
	require.NoError(t, b.Put("INCRBY", "counter", 7))
	require.NoError(t, (common.HashFieldWatch{Key: "guard", Field: "pending", Value: "attempt"}).Bind(b))
	_, err = b.Exec()
	require.ErrorContains(t, err, "unread Redis replies")
	v, err := c.ReceiveString()
	require.NoError(t, err)
	require.Equal(t, "PONG", v)
	require.False(t, s.Exists("counter"))
}

func TestWatchedTxnKeepsDBSelectionAndDistinguishesRejectedMulti(t *testing.T) {
	for _, fault := range []string{"none", "deny_multi", "reject_increment", "drop_exec"} {
		t.Run(fault, func(t *testing.T) {
			s := miniredis.RunT(t)
			c, err := NewRedisConn(config.RedisConfig{Addresses: []string{s.Addr()}})
			require.NoError(t, err)
			defer c.Close()
			s.HSet("guard", "pending", "attempt")
			require.NoError(t, s.DB(0).Set("count", "100"))
			require.NoError(t, s.DB(2).Set("count", "10"))
			if fault == "reject_increment" {
				require.NoError(t, s.DB(2).Set("count", "text"))
			}
			s.Server().SetPreHook(func(peer *server.Peer, cmd string, _ ...string) bool {
				switch {
				case cmd == "MULTI" && fault == "deny_multi":
					peer.WriteError("NOPERM MULTI")
					return true
				case cmd == "EXEC" && fault == "drop_exec":
					peer.Close()
					return true
				}
				return false
			})
			b := c.NewTxnBatcher()
			require.NoError(t, b.Put("INCRBY", "count", 7))
			require.NoError(t, (common.HashFieldWatch{Key: "guard", Field: "pending", Value: "attempt", BusinessDB: 2}).Bind(b))
			r, err := b.Receive()
			switch fault {
			case "none":
				require.NoError(t, err)
				require.NoError(t, common.CheckTxnRepliesError(r, 1))
				require.NoError(t, b.Dispatch())
				_, err = b.Exec()
				require.NoError(t, err)
				got, err := common.String(c.Do("GET", "count"))
				require.NoError(t, err)
				require.Equal(t, "17", got)
			case "deny_multi":
				require.ErrorIs(t, err, common.ErrTxnNotExecuted)
				require.ErrorContains(t, err, "NOPERM MULTI")
				got, err := common.String(c.Do("GET", "count"))
				require.NoError(t, err)
				require.Equal(t, "10", got)
			case "reject_increment":
				var frame *common.TxnReplyError
				require.ErrorAs(t, err, &frame)
				require.Len(t, frame.Replies, 3)
				got, err := common.String(c.Do("GET", "count"))
				require.NoError(t, err)
				require.Equal(t, "text", got)
			case "drop_exec":
				require.Error(t, err)
				require.NotErrorIs(t, err, common.ErrTxnNotExecuted)
				require.True(t, c.closed.Load())
			}
			got, err := s.DB(0).Get("count")
			require.NoError(t, err)
			require.Equal(t, "100", got)
			require.Equal(t, "attempt", s.DB(0).HGet("guard", "pending"))
		})
	}
}
