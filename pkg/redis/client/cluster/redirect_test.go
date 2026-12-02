package redis

import (
	"errors"
	"fmt"
	"io"
	"net"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/log"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/proto"
	"github.com/mgtv-tech/redis-GunYu/pkg/util"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestClusterHandleMoveRefreshesUnknownTargetNode(t *testing.T) {
	sourceLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen source failed: %v", err)
	}
	defer sourceLn.Close()

	targetLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen target failed: %v", err)
	}
	defer targetLn.Close()

	sourceDone := serveOnce(t, sourceLn, func(conn net.Conn) error {
		defer conn.Close()

		rd := proto.NewReader(conn, 4096)
		reply, err := rd.ReadReply()
		if err != nil {
			return err
		}
		if got, want := normalizeCommand(t, reply), []string{"cluster", "slots"}; !reflect.DeepEqual(got, want) {
			return fmt.Errorf("unexpected source command: got=%v want=%v", got, want)
		}

		_, writeErr := conn.Write([]byte(clusterSlotsReply(targetLn.Addr().String())))
		return writeErr
	})

	targetDone := serveOnce(t, targetLn, func(conn net.Conn) error {
		defer conn.Close()

		rd := proto.NewReader(conn, 4096)
		reply, err := rd.ReadReply()
		if err != nil {
			return err
		}
		if got, want := normalizeCommand(t, reply), []string{"set", "user{tag}", "1"}; !reflect.DeepEqual(got, want) {
			return fmt.Errorf("unexpected redirected command: got=%v want=%v", got, want)
		}

		_, writeErr := conn.Write([]byte("+OK\r\n"))
		return writeErr
	})

	cluster := newRedirectTestCluster()
	sourceNode := newRedirectTestNode(sourceLn.Addr().String())
	cluster.nodes[sourceNode.address] = sourceNode
	cluster.slots[hash("user{tag}")] = sourceNode

	reply, err := cluster.handleMove(sourceNode, fmt.Sprintf("MOVED 8338 %s", targetLn.Addr().String()), "set", []interface{}{[]byte("user{tag}"), []byte("1")})
	if err != nil {
		t.Fatalf("handleMove failed: %v", err)
	}
	if got, err := common.String(reply, nil); err != nil || got != common.ReplyOk {
		t.Fatalf("unexpected redirected reply: reply=%v err=%v", reply, err)
	}
	if _, err := cluster.getNodeByAddr(targetLn.Addr().String()); err != nil {
		t.Fatalf("expected moved target to be learned from refreshed topology: %v", err)
	}

	if err := <-sourceDone; err != nil {
		t.Fatalf("source server failed: %v", err)
	}
	if err := <-targetDone; err != nil {
		t.Fatalf("target server failed: %v", err)
	}
}

type movedStep struct {
	command []string
	reply   string // An empty reply executes INCRBY or GET against the endpoint's counter.
}

type movedEndpoint struct {
	address  string
	mu       sync.Mutex
	script   []movedStep
	trace    []string
	value    int
	writes   []int
	problems []error
}

func (e *movedEndpoint) respond(command []string) (string, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(command) == 0 {
		return "", fmt.Errorf("received empty command")
	}
	command[0] = strings.ToUpper(command[0])
	i := len(e.trace)
	if i >= len(e.script) {
		return "", fmt.Errorf("extra command %d: %q", i+1, command)
	}
	step := e.script[i]
	if !reflect.DeepEqual(step.command, command) {
		return "", fmt.Errorf("command %d: got %q, want %q", i+1, command, step.command)
	}
	reply := step.reply
	if reply == "" {
		switch command[0] {
		case "INCRBY":
			delta, err := strconv.Atoi(command[2])
			if err != nil {
				return "", err
			}
			e.writes = append(e.writes, delta)
			e.value += delta
			reply = fmt.Sprintf(":%d\r\n", e.value)
		case "GET":
			value := strconv.Itoa(e.value)
			reply = fmt.Sprintf("$%d\r\n%s\r\n", len(value), value)
		default:
			return "", fmt.Errorf("missing reply for command %q", command)
		}
	}
	e.trace = append(e.trace, fmt.Sprintf("%d %q -> %q value=%d", i+1, command, reply, e.value))
	return reply, nil
}

func (e *movedEndpoint) serveConn(conn net.Conn) error {
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return err
	}
	reader := proto.NewReader(conn, 4096)
	for {
		cmd, err := common.Strings(reader.ReadReply())
		if err != nil {
			return err
		}
		reply, err := e.respond(cmd)
		if err != nil {
			return err
		}
		if _, err = io.WriteString(conn, reply); err != nil {
			return err
		}
	}
}

func newMovedEndpoint(t *testing.T, name string, script ...movedStep) *movedEndpoint {
	t.Helper()
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	e := &movedEndpoint{address: ln.Addr().String(), script: script}
	recordError := func(err error) {
		if errors.Is(err, net.ErrClosed) || errors.Is(err, io.EOF) {
			return
		}
		e.mu.Lock()
		defer e.mu.Unlock()
		e.problems = append(e.problems, err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		var conns []net.Conn
		var handlers sync.WaitGroup
		for {
			conn, err := ln.Accept()
			if err != nil {
				recordError(err)
				break
			}
			conns = append(conns, conn)
			handlers.Add(1)
			go func(c net.Conn) {
				defer handlers.Done()
				recordError(e.serveConn(c))
			}(conn)
		}
		for _, conn := range conns {
			conn.Close()
		}
		handlers.Wait()
	}()
	t.Cleanup(func() {
		ln.Close()
		<-done
		t.Logf("%s %s trace=%v applied=%v", name, e.address, e.trace, e.writes)
		assert.Empty(t, e.problems, "%s server", name)
		assert.Len(t, e.trace, len(script), "%s script", name)
	})
	return e
}

func (e *movedEndpoint) checkCounter(t *testing.T, value int, writes ...int) {
	t.Helper()
	e.mu.Lock()
	defer e.mu.Unlock()
	require.Equal(t, value, e.value, "counter on %s", e.address)
	require.Equal(t, writes, e.writes, "applied increments on %s", e.address)
}

func TestClusterMOVEDRefreshFailureRecovers(t *testing.T) {
	const key = "moved:{recover}"
	const rejected = "ERR write rejected before apply"
	slot := hash(key)
	slots := []string{"CLUSTER", "SLOTS"}
	incr := func(delta int) []string { return []string{"INCRBY", key, strconv.Itoa(delta)} }
	for _, tc := range []struct {
		name         string
		firstReply   string
		secondDelta  int
		firstApplied []int
		finalApplied []int
		finalValue   int
	}{
		{"transient_target_then_learned_owner", "", 2, []int{1}, []int{1, 2}, 3},
		{"explicit_rejection_then_retry", "-" + rejected + "\r\n", 1, nil, []int{1}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			target := newMovedEndpoint(t, "target",
				movedStep{slots, "-ERR target refresh unavailable\r\n"},
				movedStep{incr(1), tc.firstReply},
				movedStep{incr(tc.secondDelta), ""},
				// GET uses Redis key discovery before slot lookup.
				movedStep{[]string{"COMMAND", "getkeys", "GET", key}, fmt.Sprintf("*1\r\n$%d\r\n%s\r\n", len(key), key)},
				movedStep{[]string{"GET", key}, ""},
			)
			moved := fmt.Sprintf("-MOVED %d %s\r\n", slot, target.address)
			source := newMovedEndpoint(t, "source",
				movedStep{incr(1), moved},
				movedStep{slots, "-ERR source refresh unavailable\r\n"},
				movedStep{incr(tc.secondDelta), moved},
				movedStep{slots, clusterSlotsReply(target.address)},
			)
			cluster := newRedirectTestCluster()
			t.Cleanup(cluster.Close)
			cluster.safeRand = util.NewSafeRand(1)
			cluster.handleMoveError = true
			sourceNode := newRedirectTestNode(source.address)
			cluster.nodes[source.address] = sourceNode
			cluster.slots[slot] = sourceNode
			require.Same(t, sourceNode, cluster.slots[slot])
			target.checkCounter(t, 0)

			raw, err := cluster.Do("INCRBY", key, "1")
			require.NoError(t, err, "transport error on first write")
			first, err := common.Int(raw, err)
			if tc.firstReply != "" {
				require.EqualError(t, err, rejected)
			} else {
				require.NoError(t, err)
				require.Equal(t, 1, first)
			}
			source.checkCounter(t, 0)
			target.checkCounter(t, len(tc.firstApplied), tc.firstApplied...)
			require.Same(t, sourceNode, cluster.slots[slot])
			require.NotContains(t, cluster.nodes, target.address)
			t.Logf("first reply=%v slot=%d owner=%s", raw, slot, cluster.slots[slot].address)

			second, err := common.Int(cluster.Do("INCRBY", key, strconv.Itoa(tc.secondDelta)))
			require.NoError(t, err)
			require.Equal(t, tc.finalValue, second)
			owner := cluster.nodes[target.address]
			require.NotNil(t, owner)
			require.Same(t, owner, cluster.slots[slot])
			source.checkCounter(t, 0)
			target.checkCounter(t, tc.finalValue, tc.finalApplied...)

			value, err := common.Int(cluster.Do("GET", key))
			require.NoError(t, err)
			require.Equal(t, tc.finalValue, value)
			require.Same(t, owner, cluster.slots[slot])
			source.checkCounter(t, 0)
			target.checkCounter(t, tc.finalValue, tc.finalApplied...)
			t.Logf("second reply=%d GET=%d slot=%d owner=%s", second, value, slot, owner.address)
		})
	}
}

func TestAskRedirectKeepsOriginalSlotOwner(t *testing.T) {
	const (
		keyName = "n{a}"
		timeout = 5 * time.Second
	)
	listen := func() *net.TCPListener {
		t.Helper()
		ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
		require.NoError(t, err)
		t.Cleanup(func() { _ = ln.Close() })
		require.NoError(t, ln.SetDeadline(time.Now().Add(timeout)))
		return ln
	}
	sourceLn, targetLn := listen(), listen()
	source := newRedirectTestNode(sourceLn.Addr().String())
	target := newRedirectTestNode(targetLn.Addr().String())
	source.readTimeout, target.readTimeout = timeout, timeout
	slot := hash(keyName)
	cluster := newRedirectTestCluster()
	t.Cleanup(cluster.Close)
	cluster.handleAskError = true
	cluster.nodes[source.address], cluster.nodes[target.address] = source, target
	cluster.slots[slot] = source

	type exchange struct {
		count int
		reply string
	}
	serve := func(ln net.Listener, commands *[][]string, script ...exchange) <-chan error {
		return serveOnce(t, ln, func(conn net.Conn) error {
			defer conn.Close()
			if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
				return err
			}
			reader := proto.NewReader(conn, 4096)
			for _, step := range script {
				for i := 0; i < step.count; i++ {
					command, err := common.Strings(reader.ReadReply())
					if err != nil {
						return fmt.Errorf("read command %d: %w", len(*commands)+1, err)
					}
					*commands = append(*commands, command)
				}
				if _, err := io.WriteString(conn, step.reply); err != nil {
					return err
				}
			}
			if extra, err := reader.Peek(1); err != io.EOF {
				return fmt.Errorf("expected connection close after %d commands, got next byte %q, error %v", len(*commands), extra, err)
			}
			return nil
		})
	}

	var sourceCommands, targetCommands [][]string
	sourceDone := serve(sourceLn, &sourceCommands,
		exchange{count: 1, reply: fmt.Sprintf("-ASK %d %s\r\n", slot, target.address)},
		exchange{count: 1, reply: ":12\r\n"},
	)
	targetDone := serve(targetLn, &targetCommands, exchange{count: 2, reply: "+OK\r\n:11\r\n"})

	first, firstErr := cluster.Do("INCR", keyName)
	ownerAfterAsk := cluster.slots[slot]
	second, secondErr := cluster.Do("INCR", keyName)
	ownerAfterSecond := cluster.slots[slot]
	cluster.Close()

	assert.NoError(t, <-sourceDone, "source server")
	assert.NoError(t, <-targetDone, "target server")
	t.Logf("slot=%d source commands=%q target commands=%q; first INCR=(%v, %v), second INCR=(%v, %v)",
		slot, sourceCommands, targetCommands, first, firstErr, second, secondErr)
	assert.NoError(t, firstErr)
	assert.Equal(t, int64(11), first)
	assert.NoError(t, secondErr)
	assert.Equal(t, int64(12), second)
	assert.Equal(t, [][]string{{"INCR", keyName}, {"INCR", keyName}}, sourceCommands)
	assert.Equal(t, [][]string{{"ASKING"}, {"INCR", keyName}}, targetCommands)
	assert.Same(t, source, ownerAfterAsk, "slot owner after ASK")
	assert.Same(t, source, ownerAfterSecond, "slot owner after second INCR")
}

func TestTxnBatcherRetriesOnAsk(t *testing.T) {
	sourceLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen source failed: %v", err)
	}
	defer sourceLn.Close()

	targetLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen target failed: %v", err)
	}
	defer targetLn.Close()

	sourceDone := serveOnce(t, sourceLn, func(conn net.Conn) error {
		defer conn.Close()

		rd := proto.NewReader(conn, 4096)
		want := [][]string{
			{"multi"},
			{"set", "user{tag}", "1"},
			{"exec"},
		}
		for _, expected := range want {
			reply, err := rd.ReadReply()
			if err != nil {
				return err
			}
			if got := normalizeCommand(t, reply); !reflect.DeepEqual(got, expected) {
				return fmt.Errorf("unexpected source command: got=%v want=%v", got, expected)
			}
		}

		_, writeErr := conn.Write([]byte(fmt.Sprintf("+OK\r\n-ASK 8338 %s\r\n", targetLn.Addr().String())))
		return writeErr
	})

	targetDone := serveOnce(t, targetLn, func(conn net.Conn) error {
		defer conn.Close()

		rd := proto.NewReader(conn, 4096)
		want := [][]string{
			{"asking"},
			{"multi"},
			{"set", "user{tag}", "1"},
			{"exec"},
		}
		for _, expected := range want {
			reply, err := rd.ReadReply()
			if err != nil {
				return err
			}
			if got := normalizeCommand(t, reply); !reflect.DeepEqual(got, expected) {
				return fmt.Errorf("unexpected ASK redirected command: got=%v want=%v", got, expected)
			}
		}

		_, writeErr := conn.Write([]byte("+OK\r\n+OK\r\n+QUEUED\r\n*1\r\n+OK\r\n"))
		return writeErr
	})

	cluster := newRedirectTestCluster()
	sourceNode := newRedirectTestNode(sourceLn.Addr().String())
	targetNode := newRedirectTestNode(targetLn.Addr().String())
	cluster.nodes[sourceNode.address] = sourceNode
	cluster.nodes[targetNode.address] = targetNode
	cluster.slots[hash("user{tag}")] = sourceNode

	batcher := &txnBatcher{cluster: cluster}
	if err := batcher.Put("set", []byte("user{tag}"), []byte("1")); err != nil {
		t.Fatalf("put failed: %v", err)
	}

	replies, err := batcher.Exec()
	if err != nil {
		t.Fatalf("exec failed: %v", err)
	}
	if len(replies) != 3 {
		t.Fatalf("unexpected reply count: %d", len(replies))
	}
	if got, err := common.String(replies[0], nil); err != nil || !strings.EqualFold(got, common.ReplyOk) {
		t.Fatalf("unexpected MULTI reply: reply=%v err=%v", replies[0], err)
	}
	if got, err := common.String(replies[1], nil); err != nil || !strings.EqualFold(got, "QUEUED") {
		t.Fatalf("unexpected QUEUED reply: reply=%v err=%v", replies[1], err)
	}
	execReplies, err := common.Values(replies[2], nil)
	if err != nil {
		t.Fatalf("unexpected EXEC reply: %v", err)
	}
	if len(execReplies) != 1 {
		t.Fatalf("unexpected EXEC reply count: %d", len(execReplies))
	}
	if got, err := common.String(execReplies[0], nil); err != nil || !strings.EqualFold(got, common.ReplyOk) {
		t.Fatalf("unexpected EXEC inner reply: reply=%v err=%v", execReplies[0], err)
	}

	if err := <-sourceDone; err != nil {
		t.Fatalf("source server failed: %v", err)
	}
	if err := <-targetDone; err != nil {
		t.Fatalf("target server failed: %v", err)
	}
}

func TestTxnBatcherDispatchPipelinesTransactionsPerNode(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen failed: %v", err)
	}
	defer ln.Close()

	serverDone := serveOnce(t, ln, func(conn net.Conn) error {
		defer conn.Close()

		rd := proto.NewReader(conn, 4096)
		want := [][]string{
			{"multi"},
			{"set", "user{tag}", "1"},
			{"exec"},
			{"multi"},
			{"set", "user{tag}", "2"},
			{"exec"},
		}
		for _, expected := range want {
			reply, err := rd.ReadReply()
			if err != nil {
				return err
			}
			if got := normalizeCommand(t, reply); !reflect.DeepEqual(got, expected) {
				return fmt.Errorf("unexpected command: got=%v want=%v", got, expected)
			}
			var response string
			switch expected[0] {
			case "multi":
				response = "+OK\r\n"
			case "set":
				response = "+QUEUED\r\n"
			case "exec":
				response = "*1\r\n+OK\r\n"
			default:
				return fmt.Errorf("unexpected transaction command: %s", expected[0])
			}
			// Redis replies as each transaction command is processed. Waiting for
			// both transactions before replying can deadlock nodePipeline when it
			// starts receiving the first transaction before the second is queued.
			if _, err := conn.Write([]byte(response)); err != nil {
				return err
			}
		}
		return nil
	})

	cluster := newRedirectTestCluster()
	node := newRedirectTestNode(ln.Addr().String())
	cluster.nodes[node.address] = node
	cluster.slots[hash("user{tag}")] = node

	first := &txnBatcher{cluster: cluster}
	if err := first.Put("set", []byte("user{tag}"), []byte("1")); err != nil {
		t.Fatalf("first put failed: %v", err)
	}
	second := &txnBatcher{cluster: cluster}
	if err := second.Put("set", []byte("user{tag}"), []byte("2")); err != nil {
		t.Fatalf("second put failed: %v", err)
	}

	if err := first.Dispatch(); err != nil {
		t.Fatalf("first dispatch failed: %v", err)
	}
	if err := second.Dispatch(); err != nil {
		t.Fatalf("second dispatch failed: %v", err)
	}

	replies, err := first.Receive()
	if err != nil {
		t.Fatalf("first receive failed: %v", err)
	}
	if len(replies) != 3 {
		t.Fatalf("unexpected first reply count: %d", len(replies))
	}
	if _, err := second.Receive(); err != nil {
		t.Fatalf("second receive failed: %v", err)
	}
	if err := <-serverDone; err != nil {
		t.Fatalf("server failed: %v", err)
	}
}

func TestBatchPipelineDispatchPipelinesCommandsPerNode(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen failed: %v", err)
	}
	defer ln.Close()

	serverDone := serveOnce(t, ln, func(conn net.Conn) error {
		defer conn.Close()

		rd := proto.NewReader(conn, 4096)
		want := [][]string{
			{"set", "user{tag}", "1"},
			{"set", "user{tag}", "2"},
		}
		for _, expected := range want {
			reply, err := rd.ReadReply()
			if err != nil {
				return err
			}
			if got := normalizeCommand(t, reply); !reflect.DeepEqual(got, expected) {
				return fmt.Errorf("unexpected command: got=%v want=%v", got, expected)
			}
			// Redis replies per command. Waiting for both commands before any
			// reply deadlocks nodePipeline, which reads as soon as no send is queued.
			if _, err := conn.Write([]byte("+OK\r\n")); err != nil {
				return err
			}
		}
		return nil
	})

	cluster := newRedirectTestCluster()
	node := newRedirectTestNode(ln.Addr().String())
	cluster.nodes[node.address] = node
	cluster.slots[hash("user{tag}")] = node

	first := cluster.NewBatcher(true)
	if err := first.Put("set", []byte("user{tag}"), []byte("1")); err != nil {
		t.Fatalf("first put failed: %v", err)
	}
	second := cluster.NewBatcher(true)
	if err := second.Put("set", []byte("user{tag}"), []byte("2")); err != nil {
		t.Fatalf("second put failed: %v", err)
	}

	if err := first.Dispatch(); err != nil {
		t.Fatalf("first dispatch failed: %v", err)
	}
	if err := second.Dispatch(); err != nil {
		t.Fatalf("second dispatch failed: %v", err)
	}
	if _, err := first.Receive(); err != nil {
		t.Fatalf("first receive failed: %v", err)
	}
	if _, err := second.Receive(); err != nil {
		t.Fatalf("second receive failed: %v", err)
	}
	if err := <-serverDone; err != nil {
		t.Fatalf("server failed: %v", err)
	}
}

func serveOnce(t *testing.T, ln net.Listener, handler func(net.Conn) error) <-chan error {
	t.Helper()

	done := make(chan error, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			done <- err
			return
		}
		done <- handler(conn)
	}()
	return done
}

func normalizeCommand(t *testing.T, reply interface{}) []string {
	t.Helper()

	values, err := common.Values(reply, nil)
	if err != nil {
		t.Fatalf("parse command values failed: %v", err)
	}

	cmd := make([]string, 0, len(values))
	for _, value := range values {
		str, err := common.String(value, nil)
		if err != nil {
			t.Fatalf("parse command value failed: %v", err)
		}
		cmd = append(cmd, strings.ToLower(str))
	}
	return cmd
}

func clusterSlotsReply(addr string) string {
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		panic(err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		panic(err)
	}

	return fmt.Sprintf("*1\r\n*3\r\n:0\r\n:16383\r\n*2\r\n$%d\r\n%s\r\n:%d\r\n", len(host), host, port)
}

func newRedirectTestCluster() *Cluster {
	cluster := &Cluster{
		nodes:        make(map[string]*redisNode),
		updateList:   make(chan updateMesg, 1),
		closeCh:      make(chan struct{}),
		connTimeout:  time.Second,
		readTimeout:  time.Second,
		writeTimeout: time.Second,
		keepAlive:    1,
		aliveTime:    time.Minute,
		logger:       log.WithLogger(config.LogModuleName("[cluster-redirect-test] ")),
	}
	cluster.pipeline = &batchPipeline{cluster: cluster}
	return cluster
}

func newRedirectTestNode(addr string) *redisNode {
	return &redisNode{
		address:      addr,
		connTimeout:  time.Second,
		readTimeout:  time.Second,
		writeTimeout: time.Second,
		keepAlive:    1,
		aliveTime:    time.Minute,
	}
}
