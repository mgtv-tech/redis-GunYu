package redis

import (
	"bufio"
	"bytes"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestClusterAuthSendsACLIdentityBeforeReusingSocket(t *testing.T) {
	for _, reply := range []string{"+OK\r\n", "closed"} {
		local, remote := net.Pipe()
		c := &redisConn{c: local, br: bufio.NewReader(local), bw: bufio.NewWriter(local), readTimeout: time.Second, writeTimeout: time.Second}
		type result struct {
			commands [][]string
			err      error
		}
		done := make(chan result, 1)
		go func() {
			defer remote.Close()
			cmd, e := readBatchOrderCommands(remote, 1, time.Second)
			if e == nil && reply != "closed" {
				_, e = remote.Write([]byte(reply))
			}
			done <- result{cmd, e}
		}()
		err := c.auth("worker:secret")
		got := <-done
		require.NoError(t, got.err)
		require.Equal(t, [][]string{{"AUTH", "worker", "secret"}}, got.commands)
		if reply == "closed" {
			require.Error(t, err)
			require.True(t, c.isClosed())
		} else {
			require.NoError(t, err)
			require.False(t, c.isClosed())
		}
		c.shutdown()
	}
}
func TestClusterStatusLineAndBulkBoundaries(t *testing.T) {
	for _, s := range []string{"\n", "\r\n", ":nan\r\n", "*-3\r\n", "$2\r\nabXX", "?x\r\n"} {
		c := redisConn{br: bufio.NewReader(strings.NewReader(s))}
		_, err := c.readReply()
		require.Error(t, err, s)
	}
	c := redisConn{br: bufio.NewReader(bytes.NewBufferString("+part 1\npart 2\nend\r\n:9\r\n"))}
	v, err := c.readReply()
	require.NoError(t, err)
	require.Equal(t, "part 1\npart 2\nend", v)
	v, err = c.readReply()
	require.NoError(t, err)
	require.EqualValues(t, 9, v)
}
