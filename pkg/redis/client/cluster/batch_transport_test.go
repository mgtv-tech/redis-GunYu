package redis

import (
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	"github.com/mgtv-tech/redis-GunYu/pkg/util"
	"github.com/stretchr/testify/require"
)

func TestBatchInterruptedBeforeReplyDoesNotRepeatIncrement(t *testing.T) {
	for _, mode := range []string{"batch", "pipeline", "transaction"} {
		mode := mode
		for _, fault := range []string{"closed", "malformed", "redis_error"} {
			fault := fault
			t.Run(mode+"/"+fault, func(t *testing.T) {
				s := miniredis.RunT(t)
				c, err := NewCluster(&Options{StartNodes: []string{s.Addr()}, ReadTimeout: time.Second, ConnTimeout: time.Second, AliveTime: time.Minute, KeepAlive: 2})
				require.NoError(t, err)
				defer c.Close()
				require.NoError(t, s.Set("{item}:qty", "7"))
				s.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
					match := "INCRBY"
					if mode == "transaction" {
						match = "EXEC"
						if fault == "redis_error" {
							match = "INCRBY"
						}
					}
					if !strings.EqualFold(match, cmd) {
						return false
					}
					switch fault {
					case "closed":
						p.Close()
					case "malformed":
						p.WriteRaw("!invalid\r\n")
					case "redis_error":
						p.WriteError("ERR rejected")
					}
					return true
				})
				batch := func() common.CmdBatcher {
					if mode == "transaction" {
						return c.NewTxnBatcher()
					}
					return c.NewBatcher(mode == "pipeline")
				}
				b := batch()
				require.NoError(t, b.Put("INCRBY", "{item}:qty", 2))
				if mode == "pipeline" {
					err = b.Dispatch()
					if err == nil {
						_, err = b.Receive()
					}
				} else {
					_, err = b.Exec()
				}
				require.Error(t, err)
				s.Server().SetPreHook(nil)
				value, err := s.Get("{item}:qty")
				require.NoError(t, err)
				require.Equal(t, "7", value)
				b = batch()
				require.NoError(t, b.Put("INCRBY", "{item}:qty", 2))
				if mode == "pipeline" {
					err = b.Dispatch()
					if err == nil {
						_, err = b.Receive()
					}
				} else {
					_, err = b.Exec()
				}
				require.NoError(t, err)
				value, err = s.Get("{item}:qty")
				require.NoError(t, err)
				require.Equal(t, "9", value)
			})
		}
	}
}

func TestTimeoutProbeClassifiesAlternativeNodeReply(t *testing.T) {
	s := miniredis.RunT(t)
	c := newRedirectTestCluster()
	defer c.Close()
	old := newRedirectTestNode("unreachable:1234")
	other := newRedirectTestNode(s.Addr())
	c.nodes[other.address] = other
	for _, reply := range []string{"DENIED blocked", "MOVED", "MOVED 3 " + old.address, "MOVED 3 unassigned:1"} {
		reply := reply
		s.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool { p.WriteError(reply); return true })
		_, err := c.handleConnTimeout(old, "GET", []interface{}{"k"})
		require.Error(t, err, fmt.Sprint(reply))
	}
	s.Server().SetPreHook(nil)
	require.NoError(t, s.Set("k", "other-node-value"))
	v, err := c.handleConnTimeout(old, "GET", []interface{}{"k"})
	require.NoError(t, err)
	require.Equal(t, []byte("other-node-value"), v)
}

func TestRedirectedTransactionRetriesEntireQueueAtImporter(t *testing.T) {
	for _, kind := range []string{"ASK", "MOVED"} {
		kind := kind
		for _, nested := range []bool{true, false} {
			nested := nested
			t.Run(fmt.Sprintf("%s/nested_%t", kind, nested), func(t *testing.T) {
				from, to := miniredis.RunT(t), miniredis.RunT(t)
				redirectAddr := to.Addr()
				c := newRedirectTestCluster()
				defer c.Close()
				source, target := newRedirectTestNode(from.Addr()), newRedirectTestNode(to.Addr())
				c.nodes[from.Addr()] = source
				c.nodes[to.Addr()] = target
				key := "{order}:value"
				c.slots[hash(key)] = source
				from.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
					if strings.EqualFold(cmd, "exec") {
						if nested {
							p.WriteLen(1)
						}
						p.WriteError(fmt.Sprintf("%s %d %s", kind, hash(key), redirectAddr))
						return true
					}
					return false
				})
				var asking atomic.Int32
				to.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
					if strings.EqualFold(cmd, "asking") {
						asking.Add(1)
						p.WriteInline("OK")
						return true
					}
					return false
				})
				txn := c.NewTxnBatcher()
				require.NoError(t, txn.Put("INCRBY", key, 4))
				_, err := txn.Exec()
				require.NoError(t, err)
				require.False(t, from.Exists(key))
				v, err := to.Get(key)
				require.NoError(t, err)
				require.Equal(t, "4", v)
				if kind == "ASK" {
					require.EqualValues(t, 1, asking.Load())
				} else {
					require.Zero(t, asking.Load())
				}
			})
		}
	}
}

func TestTransactionStopsWhenRedirectionCannotBeCompleted(t *testing.T) {
	for _, stage := range []string{"malformed", "loop", "asking_eof", "asking_refused"} {
		stage := stage
		t.Run(stage, func(t *testing.T) {
			a, b := miniredis.RunT(t), miniredis.RunT(t)
			redirectAddr := b.Addr()
			c := newRedirectTestCluster()
			defer c.Close()
			n := newRedirectTestNode(a.Addr())
			c.nodes[a.Addr()] = n
			c.nodes[b.Addr()] = newRedirectTestNode(b.Addr())
			key := "{orders}:total"
			c.slots[hash(key)] = n
			var attempts atomic.Int32
			redirect := func(p *server.Peer) {
				attempts.Add(1)
				if stage == "malformed" {
					p.WriteError("ASK 7")
					return
				}
				p.WriteError(fmt.Sprintf("ASK %d %s", hash(key), redirectAddr))
			}
			a.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
				if strings.EqualFold(cmd, "exec") {
					redirect(p)
					return true
				}
				return false
			})
			b.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
				if strings.EqualFold(cmd, "asking") {
					switch stage {
					case "asking_eof":
						p.Close()
					case "asking_refused":
						p.WriteInline("DENIED")
					default:
						p.WriteInline("OK")
					}
					return true
				}
				if strings.EqualFold(cmd, "exec") {
					redirect(p)
					return true
				}
				return false
			})
			txn := c.NewTxnBatcher()
			require.NoError(t, txn.Put("INCR", key))
			_, err := txn.Receive()
			require.Error(t, err)
			switch stage {
			case "malformed":
				require.ErrorContains(t, err, "ASK 7")
			case "loop":
				require.ErrorContains(t, err, "too many times")
				require.EqualValues(t, txnRedirectMaxRetries+1, attempts.Load())
			case "asking_refused":
				require.ErrorContains(t, err, "ASKING")
			}
			require.False(t, a.Exists(key))
			require.False(t, b.Exists(key))
		})
	}
}

func TestBatchLifecycleRejectsWrongReplyPhase(t *testing.T) {
	s := miniredis.RunT(t)
	c := newRedirectTestCluster()
	defer c.Close()
	assignRouteTestKey(c, "{k}", newRedirectTestNode(s.Addr()))
	b := c.NewBatch().(*Batch)
	reply, err := b.Exec()
	require.NoError(t, err)
	require.Empty(t, reply)
	require.ErrorIs(t, b.Dispatch(), common.ErrUnsupported)
	_, err = b.Receive()
	require.ErrorIs(t, err, common.ErrUnsupported)
	require.Zero(t, b.GetBatchSize())
	require.NoError(t, b.Put("SET", "{k}", "value"))
	require.Equal(t, 1, b.GetBatchSize())
	// Only Exec can issue writes on an ordinary batch.
	require.False(t, s.Exists("{k}"))
	_, err = b.Exec()
	require.NoError(t, err)
	c.pipeline = nil
	p := c.NewBatcher(true).(*batch2)
	require.NoError(t, p.Dispatch())
	reply, err = p.Receive()
	require.NoError(t, err)
	require.Empty(t, reply)
	require.Zero(t, p.GetBatchSize())
	require.NoError(t, p.Put("INCR", "{k}"))
	require.Equal(t, 1, p.GetBatchSize())
	_, err = p.Exec()
	require.ErrorIs(t, err, common.ErrUnsupported)
	_, err = p.Receive()
	require.ErrorIs(t, err, ErrNoConnection)
	v, err := s.Get("{k}")
	require.NoError(t, err)
	require.Equal(t, "value", v)
}

func TestImportingNodeErrorsAreReportedWithoutRepeatingCommand(t *testing.T) {
	for _, stage := range []string{"asking", "reply", "closed"} {
		t.Run(stage, func(t *testing.T) {
			db := miniredis.RunT(t)
			cluster := newRedirectTestCluster()
			defer cluster.Close()
			node := newRedirectTestNode(db.Addr())
			cluster.nodes[node.address] = node
			if stage == "closed" {
				node.shutdown()
			} else {
				db.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
					if strings.EqualFold(cmd, "ASKING") {
						if stage == "asking" {
							p.WriteError("ERR import unavailable")
						} else {
							p.WriteInline("OK")
						}
						return true
					}
					if strings.EqualFold(cmd, "GET") {
						p.Close()
						return true
					}
					return false
				})
			}
			_, err := cluster.handleAsk(node, "ASK 12 "+node.address, "GET", []interface{}{"key"})
			require.ErrorContains(t, err, "handleAsk")
		})
	}
}

func TestNodeIntrospectionFailsClosedAfterTopologyLoss(t *testing.T) {
	c := newRedirectTestCluster()
	c.safeRand = util.NewSafeRand(1)
	defer c.Close()
	_, err := c.ChooseNodeWithCmdStrict("custom", "key")
	require.ErrorContains(t, err, "no node found")
	s := miniredis.RunT(t)
	node := newRedirectTestNode(s.Addr())
	for slot := range c.slots {
		c.slots[slot] = node
	}
	c.nodes[node.address] = node
	s.SetError("DENIED introspection")
	_, err = c.ChooseNodeWithCmdStrict("custom", "key")
	require.ErrorContains(t, err, "DENIED")
	for _, cmd := range []string{"MOVED", "ASK"} {
		var reply interface{}
		if cmd == "ASK" {
			reply, err = c.handleAsk(node, cmd, "GET", []interface{}{"key"})
		} else {
			reply, err = c.handleMove(node, cmd, "GET", []interface{}{"key"})
		}
		require.ErrorContains(t, err, "invalid response")
		require.Nil(t, reply)
	}
}
