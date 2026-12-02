package conn

import (
	"strings"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/stretchr/testify/require"
)

func TestDisconnectedBatchesLeaveQueuedValueUnapplied(t *testing.T) {
	for _, txn := range []bool{false, true} {
		txn := txn
		for _, split := range []bool{true, false} {
			s := miniredis.RunT(t)
			require.NoError(t, s.Set("n", "5"))
			cfg := config.RedisConfig{Addresses: []string{s.Addr()}}
			c, err := NewRedisConn(cfg)
			require.NoError(t, err)
			s.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
				target := "INCRBY"
				if txn {
					target = "EXEC"
				}
				if strings.EqualFold(cmd, target) {
					p.Close()
					return true
				}
				return false
			})
			b := c.NewBatcher(false)
			if txn {
				b = c.NewTxnBatcher()
			}
			require.NoError(t, b.Put("INCRBY", "n", 1))
			if split {
				err = b.Dispatch()
				if err == nil {
					_, err = b.Receive()
				}
			} else {
				_, err = b.Exec()
			}
			require.Error(t, err)
			c.Close()
			s.Server().SetPreHook(nil)
			v, err := s.Get("n")
			require.NoError(t, err)
			require.Equal(t, "5", v)
			next, err := NewRedisConn(cfg)
			require.NoError(t, err)
			_, err = next.Do("INCRBY", "n", 1)
			require.NoError(t, err)
			next.Close()
			v, err = s.Get("n")
			require.NoError(t, err)
			require.Equal(t, "6", v)
		}
	}
}
