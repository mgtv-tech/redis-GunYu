package redis

import (
	"io"
	"net"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	"github.com/mgtv-tech/redis-GunYu/pkg/util"
	"github.com/stretchr/testify/require"
)

func TestIdleSweepPreservesFreshConnection(t *testing.T) {
	node := &redisNode{keepAlive: 2, aliveTime: time.Minute}
	defer node.shutdown()
	add := func() (*redisConn, net.Conn) {
		local, peer := net.Pipe()
		t.Cleanup(func() { peer.Close(); local.Close() })
		conn := &redisConn{c: local}
		node.releaseConn(conn)
		return conn, peer
	}
	old, peer := add()
	old.t = util.XTimeNow().Add(-2 * time.Minute)
	fresh, _ := add()
	c := &Cluster{aliveTime: time.Minute, nodes: map[string]*redisNode{"idle": node, "busy": {}}}
	c.nodes["busy"].accessTime.Store(util.XTimeNow().Unix())
	require.Equal(t, []*redisNode{node}, c.getExpiredNodes())
	require.NoError(t, peer.SetReadDeadline(time.Now().Add(time.Second)))
	node.releaseIdleConns()
	_, err := peer.Read(make([]byte, 1))
	require.ErrorIs(t, err, io.EOF)
	conn, err := node.getConn()
	require.NoError(t, err)
	require.Same(t, fresh, conn)
	node.releaseConn(conn)
	node.shutdown()
	_, err = node.getConn()
	require.ErrorContains(t, err, "closed")
	reply, err := node.do("INCRBY", "invoice", 1)
	require.ErrorContains(t, err, "closed")
	require.Nil(t, reply)
	require.Empty(t, node.getIdleConns())
}

func TestBatchScopeFailuresDoNotApplyQueuedWrites(t *testing.T) {
	s := miniredis.RunT(t)
	c, err := NewCluster(&Options{StartNodes: []string{s.Addr()}, ConnTimeout: time.Second, AliveTime: time.Minute, KeepAlive: 2})
	require.NoError(t, err)
	defer c.Close()
	for _, pipe := range []bool{false, true} {
		run := func(b common.CmdBatcher) ([]interface{}, error) {
			if !pipe {
				return b.Exec()
			}
			if err := b.Dispatch(); err != nil {
				return nil, err
			}
			return b.Receive()
		}
		b := c.NewBatcher(pipe)
		require.NoError(t, b.Put("SET", "{x}key", "discarded"))
		require.Error(t, b.Put("MGET", "a", "b"))
		_, err = run(b)
		require.Error(t, err)
		require.False(t, s.Exists("{x}key"))
		b = c.NewBatcher(pipe)
		require.NoError(t, b.Put("SELECT", 0))
		require.NoError(t, b.Put("SET", "{x}key", "saved"))
		_, err = run(b)
		require.NoError(t, err)
		b = c.NewBatcher(pipe)
		require.NoError(t, b.Put("KEYS", "{x}*"))
		v, err := run(b)
		require.NoError(t, err)
		require.Equal(t, []interface{}{[]interface{}{[]byte("{x}key")}}, v)
		s.Del("{x}key")
	}
	txn := c.NewTxnBatcher()
	require.NoError(t, txn.Put("SET", "{x}first", "one"))
	require.ErrorIs(t, txn.Put("SET", "{y}second", "two"), common.ErrCrossSlots)
	_, err = txn.Exec()
	require.ErrorIs(t, err, common.ErrCrossSlots)
	require.False(t, s.Exists("{x}first"))
	require.False(t, s.Exists("{y}second"))
}

func TestRoutingTransactionReleasesNodeAfterExec(t *testing.T) {
	c := newRedirectTestCluster()
	defer c.Close()
	a, b := newRedirectTestNode("a"), newRedirectTestNode("b")
	assignRouteTestKey(c, "{east}", a)
	assignRouteTestKey(c, "{west}", b)
	_, err := c.ChooseNodeWithCmd("MULTI")
	require.NoError(t, err)
	node, err := c.ChooseNodeWithCmd("INCRBY", "{east}", "2")
	require.NoError(t, err)
	require.Same(t, a, node)
	_, err = c.ChooseNodeWithCmd("INCRBY", "{west}", "3")
	require.ErrorIs(t, err, common.ErrCrossSlots)
	_, err = c.ChooseNodeWithCmd("EXEC")
	require.NoError(t, err)
	node, err = c.ChooseNodeWithCmd("INCRBY", "{west}", "3")
	require.NoError(t, err)
	require.Same(t, b, node)
	for _, cmd := range []struct {
		name string
		args []interface{}
	}{
		{"MSET", nil}, {"MSETNX", []interface{}{struct{}{}, 42}}, {"MSET", []interface{}{"unassigned", "v"}}, {"SET", nil},
	} {
		node, err := c.ChooseNodeWithCmd(cmd.name, cmd.args...)
		require.Error(t, err)
		require.Nil(t, node)
	}
	v, err := c.Do("SELECT", 0)
	require.NoError(t, err)
	require.Nil(t, v)
}

func TestFailedRedirectionPreservesOriginalRoute(t *testing.T) {
	c := newRedirectTestCluster()
	defer c.Close()
	source := newRedirectTestNode("source")
	assignRouteTestKey(c, "{x}", source)
	for _, tc := range []struct {
		msg  common.RedisError
		want error
	}{{"ASK missing", common.ErrAsk}, {"MOVED missing", common.ErrMove}} {
		for _, enabled := range []bool{false, true} {
			c.handleAskError = enabled
			c.handleMoveError = enabled
			v, err := c.handleReply(source, tc.msg, "INCRBY", "{x}", "1")
			require.Nil(t, v)
			require.ErrorIs(t, err, tc.want)
			if enabled {
				require.ErrorContains(t, err, "invalid response")
			}
			owner, err := c.ChooseNodeWithCmd("INCRBY", "{x}", "1")
			require.NoError(t, err)
			require.Same(t, source, owner)
		}
	}
}

func TestPipelineSendFailureReleasesPendingRequests(t *testing.T) {
	s := miniredis.RunT(t)
	node := newRedirectTestNode(s.Addr())
	p := newNodePipeline(node)
	defer p.Close()
	started, allow := make(chan struct{}), make(chan struct{})
	first := newNodePipelineRequest(func(c *redisConn) error { close(started); <-allow; return nil }, func(c *redisConn) ([]interface{}, error) { return nil, io.ErrUnexpectedEOF })
	rejected := newNodePipelineRequest(func(c *redisConn) error { return io.ErrClosedPipe }, nil)
	require.NoError(t, p.Submit(first))
	<-started
	err := p.Submit(rejected)
	close(allow)
	require.NoError(t, err)
	for _, req := range []*nodePipelineRequest{first, rejected} {
		_, err = req.Wait()
		require.ErrorIs(t, err, io.ErrClosedPipe)
	}
	next := newNodePipelineRequest(func(c *redisConn) error {
		if err := c.send("INCRBY", "counter", "2"); err != nil {
			return err
		}
		return c.flush()
	}, func(c *redisConn) ([]interface{}, error) { v, err := c.receive(); return []interface{}{v}, err })
	require.NoError(t, p.Submit(next))
	v, err := next.Wait()
	require.NoError(t, err)
	require.Equal(t, []interface{}{int64(2)}, v)
	got, err := s.Get("counter")
	require.NoError(t, err)
	require.Equal(t, "2", got)
}
