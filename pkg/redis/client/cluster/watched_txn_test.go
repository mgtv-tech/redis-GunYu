package redis

import (
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	"github.com/mgtv-tech/redis-GunYu/pkg/util"
	"github.com/stretchr/testify/require"
)

func TestWatchedClusterTransactionRechecksDestination(t *testing.T) {
	for _, kind := range []string{"MOVED", "ASK"} {
		for _, stage := range []string{"WATCH", "EXEC"} {
			for _, present := range []bool{true, false} {
				t.Run(fmt.Sprintf("%s/%s/guard_%t", kind, stage, present), func(t *testing.T) {
					from, to := miniredis.RunT(t), miniredis.RunT(t)
					c := newRedirectTestCluster()
					defer c.Close()
					source, dest := newRedirectTestNode(from.Addr()), newRedirectTestNode(to.Addr())
					const key, guard = "{item}:count", "{item}:guard"
					c.nodes[source.address], c.nodes[dest.address] = source, dest
					c.slots[hash(key)] = source
					from.HSet(guard, "p", "attempt")
					if present {
						to.HSet(guard, "p", "attempt")
					}
					from.Server().SetPreHook(func(p *server.Peer, cmd string, _ ...string) bool {
						if strings.EqualFold(cmd, stage) {
							p.WriteError(fmt.Sprintf("%s %d %s", kind, hash(key), dest.address))
							return true
						}
						return false
					})
					var asked, watched atomic.Int32
					to.Server().SetPreHook(func(p *server.Peer, cmd string, _ ...string) bool {
						switch strings.ToUpper(cmd) {
						case "ASKING":
							asked.Add(1)
							p.WriteInline("OK")
							return true
						case "WATCH":
							watched.Add(1)
						}
						return false
					})
					b := c.NewTxnBatcher()
					require.NoError(t, b.Put("INCRBY", key, 7))
					require.NoError(t, (common.HashFieldWatch{Key: guard, Field: "p", Value: "attempt"}).Bind(b))
					r, err := b.Receive() // implicit first dispatch
					if present {
						require.NoError(t, err)
						require.NoError(t, common.CheckTxnRepliesError(r, 1))
						require.NoError(t, b.Dispatch())
						_, err = b.Exec()
						require.NoError(t, err)
						v, err := to.Get(key)
						require.NoError(t, err)
						require.Equal(t, "7", v)
					} else {
						require.ErrorIs(t, err, common.ErrTxnNotExecuted)
						require.ErrorContains(t, err, "reservation changed")
						require.False(t, to.Exists(key))
					}
					require.False(t, from.Exists(key))
					require.EqualValues(t, 1, watched.Load())
					if kind == "ASK" {
						require.EqualValues(t, 3, asked.Load())
					} else {
						require.Zero(t, asked.Load())
					}
				})
			}
		}
	}
}

func TestWatchedClusterTransactionRejectsUnsafeRoutes(t *testing.T) {
	const key, guard = "{group}:qty", "{group}:guard"
	for _, fault := range []string{"cross_slot", "nonzero_db", "unrouted", "closed_node", "malformed_redirect", "redirect_loop", "denied_watch", "script_writes_then_redirects", "malformed_exec", "lost_exec"} {
		t.Run(fault, func(t *testing.T) {
			from, to := miniredis.RunT(t), miniredis.RunT(t)
			c := newRedirectTestCluster()
			defer c.Close()
			source, dest := newRedirectTestNode(from.Addr()), newRedirectTestNode(to.Addr())
			c.nodes[source.address], c.nodes[dest.address] = source, dest
			c.slots[hash(key)] = source
			from.HSet(guard, "p", "attempt")
			to.HSet(guard, "p", "attempt")
			b := c.NewTxnBatcher()
			w := common.HashFieldWatch{Key: guard, Field: "p", Value: "attempt"}
			if fault == "unrouted" {
				require.Error(t, w.Bind(b))
				return
			}
			if fault == "script_writes_then_redirects" {
				// A Redis error at runtime can coexist with a successful write.
				script := fmt.Sprintf("redis.call('INCRBY',KEYS[1],7); return redis.error_reply('MOVED %d %s')", hash(key), dest.address)
				require.NoError(t, b.Put("EVAL", script, 1, key))
			} else {
				require.NoError(t, b.Put("INCRBY", key, 7))
			}
			switch fault {
			case "nonzero_db":
				w.BusinessDB = 1
				require.Error(t, w.Bind(b))
				return
			case "cross_slot":
				w.Key = "{other}:guard"
				require.NotEqual(t, hash(w.Key), hash(key))
				require.Error(t, w.Bind(b))
				return
			case "closed_node":
				source.shutdown()
			}
			var attempts atomic.Int32
			from.Server().SetPreHook(func(p *server.Peer, cmd string, _ ...string) bool {
				if strings.EqualFold(cmd, "WATCH") {
					attempts.Add(1)
					switch fault {
					case "malformed_redirect":
						p.WriteError("MOVED invalid")
						return true
					case "redirect_loop":
						p.WriteError(fmt.Sprintf("MOVED %d %s", hash(key), source.address))
						return true
					case "denied_watch":
						p.WriteError("NOPERM WATCH")
						return true
					}
				}
				if strings.EqualFold(cmd, "EXEC") {
					switch fault {
					case "malformed_exec":
						p.WriteRaw("$-1\r\n")
						return true
					case "lost_exec":
						p.Close()
						return true
					}
				}
				return false
			})
			require.NoError(t, w.Bind(b))
			// Dispatch observes the error in time for the sender to stop.
			err := b.Dispatch()
			require.Error(t, err)
			_, again := b.Receive()
			require.EqualError(t, again, err.Error())
			switch fault {
			case "script_writes_then_redirects":
				require.NotErrorIs(t, err, common.ErrTxnNotExecuted)
				v, e := from.Get(key)
				require.NoError(t, e)
				require.Equal(t, "7", v)
			case "lost_exec", "malformed_exec":
				require.NotErrorIs(t, err, common.ErrTxnNotExecuted)
				require.EqualValues(t, 1, attempts.Load())
			default:
				require.ErrorIs(t, err, common.ErrTxnNotExecuted)
				require.False(t, from.Exists(key))
			}
			if fault == "redirect_loop" {
				require.EqualValues(t, txnRedirectMaxRetries+1, attempts.Load())
			}
			require.False(t, to.Exists(key))
		})
	}
}

func TestTransactionSlotIsFixedDuringBatchConstruction(t *testing.T) {
	const key, other = "{order}:value", "{another}:value"
	from, to := miniredis.RunT(t), miniredis.RunT(t)
	c := newRedirectTestCluster()
	defer c.Close()
	a, b := newRedirectTestNode(from.Addr()), newRedirectTestNode(to.Addr())
	c.nodes[a.address], c.nodes[b.address] = a, b
	c.safeRand = util.NewSafeRand(1)
	for slot := range c.slots {
		c.slots[slot] = a
	}
	for _, fault := range []string{"second_slot_on_same_primary", "slot_moved_while_queuing", "different_slots_in_one_command", "keyless", "valid"} {
		t.Run(fault, func(t *testing.T) {
			c.slots[hash(key)], c.slots[hash(other)] = a, a
			batch := c.NewTxnBatcher().(*txnBatcher)
			_, ok := batch.TransactionSlot()
			require.False(t, ok)
			require.Zero(t, batch.Len())
			require.NoError(t, batch.Put("select", 0))
			require.Zero(t, batch.Len())
			r, err := batch.Receive()
			require.NoError(t, err)
			require.Empty(t, r)
			require.NoError(t, batch.Put("incrby", key, 7))
			slot, ok := batch.TransactionSlot()
			require.True(t, ok)
			require.Equal(t, hash(key), slot)
			switch fault {
			case "second_slot_on_same_primary":
				err = batch.Put("set", other, "x")
			case "slot_moved_while_queuing":
				c.slots[hash(key)] = b
				err = batch.Put("set", key, "x")
			case "different_slots_in_one_command":
				err = batch.Put("mset", key, "x", other, "y")
			case "keyless":
				err = batch.Put("ping")
			case "valid":
				w := common.HashFieldWatch{Key: "{order}:guard", Field: "p", Value: "attempt"}
				from.HSet(w.Key, w.Field, w.Value)
				require.NoError(t, w.Bind(batch))
				_, err = batch.Exec()
				require.NoError(t, err)
				v, err := from.Get(key)
				require.NoError(t, err)
				require.Equal(t, "7", v)
				return
			}
			require.Error(t, err)
			_, err = batch.Receive()
			require.Error(t, err)
			_, err = batch.Exec()
			require.Error(t, err)
			require.False(t, from.Exists(key))
			require.False(t, to.Exists(key))
		})
	}
}
