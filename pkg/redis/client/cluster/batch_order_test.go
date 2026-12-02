package redis

import (
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/proto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBatchRepliesFollowPutOrderAcrossNodes(t *testing.T) {
	const timeout = 5 * time.Second
	tests := []struct {
		name   string
		replyB string
		errB   error
	}{
		{name: "replies_in_put_order", replyB: "+B1\r\n"},
		{name: "redis_error_from_b", replyB: "-ERR injected\r\n", errB: common.RedisError("ERR injected")},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			listen := func() *net.TCPListener {
				t.Helper()
				ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
				require.NoError(t, err)
				t.Cleanup(func() { _ = ln.Close() })
				require.NoError(t, ln.SetDeadline(time.Now().Add(timeout)))
				return ln
			}
			lnA, lnB := listen(), listen()
			cluster := newRedirectTestCluster()
			t.Cleanup(cluster.Close)
			nodeA := newRedirectTestNode(lnA.Addr().String())
			nodeB := newRedirectTestNode(lnB.Addr().String())
			nodeA.readTimeout, nodeB.readTimeout = timeout, timeout
			cluster.nodes[nodeA.address], cluster.nodes[nodeB.address] = nodeA, nodeB
			cluster.slots[hash("k{a}")], cluster.slots[hash("k{b}")] = nodeA, nodeB
			// Supply COMMAND GETKEYS metadata for GET, which is absent from the static table.
			cluster.commandGetKeysFn = func(cmd string, args ...interface{}) ([]string, error) {
				if cmd != "GET" || len(args) != 1 {
					return nil, fmt.Errorf("unexpected key lookup: %s %v", cmd, args)
				}
				keyName, err := key(args[0])
				if err != nil {
					return nil, err
				}
				return []string{keyName}, nil
			}

			batch := cluster.NewBatch()
			require.NoError(t, batch.Put("GET", "x{a}"))
			require.NoError(t, batch.Put("GET", "y{b}"))
			require.NoError(t, batch.Put("GET", "z{a}"))
			require.Equal(t, 3, batch.Len())

			bReplied := make(chan struct{})
			var commandsA, commandsB [][]string
			doneA := serveOnce(t, lnA, func(conn net.Conn) error {
				defer conn.Close()
				var err error
				commandsA, err = readBatchOrderCommands(conn, 2, timeout)
				if err != nil {
					return err
				}
				select {
				case <-bReplied:
				case <-time.After(timeout):
					return fmt.Errorf("node A timed out waiting for node B to reply")
				}
				_, err = io.WriteString(conn, "+A1\r\n+A2\r\n")
				return err
			})
			doneB := serveOnce(t, lnB, func(conn net.Conn) error {
				defer conn.Close()
				var err error
				commandsB, err = readBatchOrderCommands(conn, 1, timeout)
				if err != nil {
					return err
				}
				if _, err := io.WriteString(conn, tc.replyB); err != nil {
					return err
				}
				close(bReplied)
				return nil
			})

			replies, err := batch.Exec()
			assert.NoError(t, <-doneA, "node A server")
			assert.NoError(t, <-doneB, "node B server")
			t.Logf("node A received %q, node B received %q; Exec returned replies=%v error=%v", commandsA, commandsB, replies, err)
			assert.Equal(t, [][]string{{"GET", "x{a}"}, {"GET", "z{a}"}}, commandsA)
			assert.Equal(t, [][]string{{"GET", "y{b}"}}, commandsB)
			if tc.errB != nil {
				assert.ErrorIs(t, err, tc.errB)
				assert.ErrorContains(t, err, "reply[1]")
				assert.Nil(t, replies)
				return
			}
			assert.NoError(t, err)
			assert.Equal(t, []interface{}{"A1", "B1", "A2"}, replies)
		})
	}
}

func readBatchOrderCommands(conn net.Conn, count int, timeout time.Duration) ([][]string, error) {
	if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
		return nil, err
	}
	reader := proto.NewReader(conn, 4096)
	commands := make([][]string, 0, count)
	for i := 0; i < count; i++ {
		command, err := common.Strings(reader.ReadReply())
		if err != nil {
			return commands, fmt.Errorf("read command %d: %w", i+1, err)
		}
		commands = append(commands, command)
	}
	return commands, nil
}
