package redis

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	"github.com/stretchr/testify/require"
)

func TestClusterReplyFramesAndTruncation(t *testing.T) {
	for _, tc := range []struct {
		name, wire string
		want       interface{}
		err        string
	}{
		{"nested", "*5\r\n+PONG\r\n$3\r\na\x00b\r\n$-1\r\n:-42\r\n-ERR value\r\n", []interface{}{"PONG", []byte("a\x00b"), nil, int64(-42), common.RedisError("ERR value")}, ""},
		{"long_status", "+" + strings.Repeat("x", 256) + "\r\n", strings.Repeat("x", 256), ""},
		{"unknown", "?bad\r\n", nil, "invalid response"}, {"empty", "\r\n", nil, "size is 0"}, {"integer", ":-\r\n", nil, "parse int"},
		{"digit", ":12x\r\n", nil, "invalid response"}, {"nil_array", "*-1\r\n", nil, "nil reply"},
		{"bad_suffix", "$2\r\nab!!", nil, "invalid response"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &redisConn{br: bufio.NewReaderSize(strings.NewReader(tc.wire+"+OK\r\n"), 16)}
			c.pending.Store(2)
			value, err := c.receive()
			if tc.err != "" {
				require.ErrorContains(t, err, tc.err)
			} else {
				require.NoError(t, err)
				require.Equal(t, tc.want, value)
			}
			next, err := c.receive()
			require.NoError(t, err)
			require.Equal(t, "OK", next)
			_, err = c.receive()
			require.ErrorContains(t, err, "no more pending")
		})
	}
	c := &redisConn{br: bufio.NewReader(strings.NewReader("*2\r\n+OK\r\n$5\r\na"))}
	c.pending.Store(1)
	_, err := c.receive()
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
}

func TestClusterBatchRepliesAcrossConnectionReuse(t *testing.T) {
	s := miniredis.RunT(t)
	s.RequireAuth("test-password")
	c, err := NewCluster(&Options{StartNodes: []string{s.Addr()}, Password: "test-password", KeepAlive: 2, AliveTime: time.Minute, ConnTimeout: time.Second, ReadTimeout: time.Second, WriteTimeout: time.Second})
	require.NoError(t, err)
	defer c.Close()
	for _, split := range []bool{false, true} {
		b := c.NewBatcher(split)
		require.NoError(t, b.Put("HSET", "{x}h", "n", int8(-4), "u", uint64(99), "f", float64(1.25)))
		require.NoError(t, b.Put("HSET", "{x}h", "bin", []byte("a\x00b")))
		require.Equal(t, 2, b.Len())
		var result []interface{}
		if split {
			require.NoError(t, b.Dispatch())
			result, err = b.Receive()
		} else {
			result, err = b.Exec()
		}
		require.NoError(t, err)
		if split {
			require.Equal(t, []interface{}{int64(0), int64(0)}, result)
		} else {
			require.Equal(t, []interface{}{int64(3), int64(1)}, result)
		}
		require.Equal(t, "-4", s.HGet("{x}h", "n"))
		require.Equal(t, "99", s.HGet("{x}h", "u"))
		require.Equal(t, "1.25", s.HGet("{x}h", "f"))
		require.Equal(t, "a\x00b", s.HGet("{x}h", "bin"))
	}
	count := 0
	c.IterateNodes(func(addr string, v interface{}, err error) {
		count++
		require.Equal(t, s.Addr(), addr)
		require.NoError(t, err)
		require.Equal(t, "PONG", v)
	}, "PING")
	require.Equal(t, 1, count)
}

func TestClusterNumericArgsOnWire(t *testing.T) {
	var wire bytes.Buffer
	c := &redisConn{bw: bufio.NewWriter(&wire)}
	err := c.send("RPUSH", "list", int8(-2), int32(-3), int(-4), int64(-5), uint8(2), uint32(3), uint(4), uint64(5), 1.25)
	require.NoError(t, err)
	require.NoError(t, c.flush())
	want := "*11\r\n"
	for _, s := range []string{"RPUSH", "list", "-2", "-3", "-4", "-5", "2", "3", "4", "5", "1.25"} {
		want += fmt.Sprintf("$%d\r\n%s\r\n", len(s), s)
	}
	require.Equal(t, want, wire.String())
}

func TestClusterRetriesServerTimeoutBeforeNextRequest(t *testing.T) {
	const key = "queued:{timeout}"
	first := []string{"INCRBY", key, "2"}
	next := []string{"INCRBY", key, "1"}
	for _, tc := range []struct{ name, reply, failure string }{
		{"accepted", "", ""},
		{"fallback_rejected", "-ERR refused\r\n", "ERR refused"},
		{"invalid_redirect", "-MOVED unknown\r\n", "invalid response"},
		{"redirect_back", "same", "connection timeout"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := newMovedEndpoint(t, "source", movedStep{first, "-ECONNTIMEOUT temporary\r\n"}, movedStep{next, ""})
			reply := tc.reply
			if reply == "same" {
				reply = fmt.Sprintf("-MOVED %d %s\r\n", hash(key), source.address)
			}
			fallback := newMovedEndpoint(t, "fallback", movedStep{first, reply})
			c := newRedirectTestCluster()
			defer c.Close()
			node := newRedirectTestNode(source.address)
			c.nodes[source.address] = node
			c.nodes[fallback.address] = newRedirectTestNode(fallback.address)
			c.slots[hash(key)] = node
			n, err := common.Int(c.Do("INCRBY", key, "2"))
			if tc.failure == "" {
				require.NoError(t, err)
				require.Equal(t, 2, n)
				fallback.checkCounter(t, 2, 2)
			} else {
				require.ErrorContains(t, err, tc.failure)
				fallback.checkCounter(t, 0)
			}
			source.checkCounter(t, 0)
			n, err = common.Int(c.Do("INCRBY", key, "1"))
			require.NoError(t, err)
			require.Equal(t, 1, n)
			source.checkCounter(t, 1, 1)
		})
	}
}
