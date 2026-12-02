package redis

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/stretchr/testify/require"
)

func TestExpiredLockCannotAlterSuccessor(t *testing.T) {
	s := miniredis.RunT(t)
	cfg := config.RedisConfig{Type: config.RedisTypeStandalone, Addresses: []string{s.Addr()}}
	a, err := NewSRedisLocker(cfg, "lease", "a", 2000)
	require.NoError(t, err)
	defer a.Close()
	b, err := NewSRedisLocker(cfg, "lease", "b", 4000)
	require.NoError(t, err)
	defer b.Close()
	require.NoError(t, a.Lock())
	require.Error(t, b.Lock())
	s.FastForward(3 * time.Second)
	require.NoError(t, b.Lock())
	s.FastForward(time.Second)
	require.ErrorIs(t, a.Renew(), ErrLockBusy)
	require.ErrorIs(t, a.Unlock(), ErrLockBusy)
	require.Equal(t, 3*time.Second, s.TTL("lease"))
	require.NoError(t, b.Renew())
	require.Equal(t, 4*time.Second, s.TTL("lease"))
	v, err := s.Get("lease")
	require.NoError(t, err)
	require.Equal(t, "b", v)
	require.NoError(t, b.Unlock())
	require.False(t, s.Exists("lease"))
}

func TestReplicationSetupRejectsUnexpectedAcknowledgements(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(*StandaloneRedis) error
	}{
		{"port", func(s *StandaloneRedis) error { return s.SendPSyncListeningPort(19000) }},
		{"capabilities", (*StandaloneRedis).SendPSyncCapabilities},
		{"db", func(s *StandaloneRedis) error { return s.SelectDB(2) }},
		{"auth", func(s *StandaloneRedis) error { return s.AuthPassword("AUTH", "fixture") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cli := &stubPSyncClient{writer: bufio.NewWriter(io.Discard), results: []psyncReceiveResult{{reply: "OK"}, {reply: "DENIED"}, {err: io.ErrUnexpectedEOF}}}
			s := &StandaloneRedis{cli: cli}
			require.NoError(t, tc.setup(s))
			require.ErrorContains(t, tc.setup(s), "DENIED")
			require.ErrorIs(t, tc.setup(s), io.ErrUnexpectedEOF)
		})
	}
}

func TestBoundedReplicationCopyPreservesSuffix(t *testing.T) {
	r := bytes.NewBufferString("a\x00bc")
	var dst bytes.Buffer
	buf := make([]byte, 8)
	for _, limit := range []int64{0, -1} {
		_, err := Iocopy(r, &dst, buf, limit)
		require.Error(t, err)
	}
	n, err := Iocopy(r, &dst, buf, 3)
	require.NoError(t, err)
	require.Equal(t, 3, n)
	require.Equal(t, "a\x00b", dst.String())
	require.Equal(t, "c", r.String())
	n, err = Iocopy(r, &dst, buf, 3)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	_, err = Iocopy(r, &dst, buf, 3)
	require.ErrorIs(t, err, io.EOF)
}

func TestSelectedDatabaseCommandsPreserveRedisValues(t *testing.T) {
	s := miniredis.RunT(t)
	c, err := NewStandaloneRedis(config.RedisConfig{Addresses: []string{s.Addr()}})
	require.NoError(t, err)
	defer c.Close()
	require.NoError(t, c.SelectDB(3))
	cli := c.Client()
	key := []byte("items")
	require.NoError(t, rpush(cli, key, []byte("tail")))
	require.NoError(t, lpush(cli, key, []byte("head")))
	got, err := s.DB(3).List("items")
	require.NoError(t, err)
	require.Equal(t, []string{"head", "tail"}, got)
	require.NoError(t, sadd(cli, []byte("members"), []byte("m")))
	require.NoError(t, hset(cli, []byte("attributes"), []byte("f"), []byte("v")))
	require.NoError(t, zadd(cli, []byte("scores"), []byte(Float64ToByte(1.5)), []byte("m")))
	require.NoError(t, set(cli, []byte("value"), []byte("s")))
	score, err := s.DB(3).ZScore("scores", "m")
	require.NoError(t, err)
	require.Equal(t, 1.5, score)
	require.Equal(t, "v", s.DB(3).HGet("attributes", "f"))
	require.False(t, s.DB(0).Exists("items"))
	for _, err := range []error{rpush(cli, []byte("value"), key), lpush(cli, []byte("value"), key), hset(cli, []byte("value"), key, key), sadd(cli, []byte("value"), key), zadd(cli, []byte("value"), []byte("1"), key)} {
		require.ErrorContains(t, err, "WRONGTYPE")
	}
}

func TestReplicationInfoRequiresBulkReply(t *testing.T) {
	for _, wire := range []string{"+OK\r\n", "$8\r\ncut"} {
		s := &StandaloneRedis{cli: &stubPSyncClient{reader: bufio.NewReader(strings.NewReader(wire))}}
		a, b, err := s.GetInfoReplication()
		require.Error(t, err)
		require.Empty(t, a)
		require.Empty(t, b)
	}
}

func TestHandshakeSendFailureStopsBeforeReadingReply(t *testing.T) {
	down := errors.New("transport closed")
	for _, fn := range []func(*StandaloneRedis) error{
		func(c *StandaloneRedis) error { return c.AuthPassword("auth", "pass") },
		func(c *StandaloneRedis) error { return c.SelectDB(1) },
		func(c *StandaloneRedis) error { _, _, err := c.GetInfoReplication(); return err },
		func(c *StandaloneRedis) error { return c.SendPSyncListeningPort(9000) },
		(*StandaloneRedis).SendPSyncCapabilities,
	} {
		stub := &brokenHandshake{stubPSyncClient: stubPSyncClient{writer: bufio.NewWriter(failedWriter{down}), results: []psyncReceiveResult{{reply: "untouched"}}}, err: down}
		require.ErrorIs(t, fn(&StandaloneRedis{cli: stub}), down)
		require.Len(t, stub.results, 1)
	}
}

type brokenHandshake struct {
	stubPSyncClient
	err error
}

func (c *brokenHandshake) SendAndFlush(string, ...interface{}) error { return c.err }

type failedWriter struct{ err error }

func (w failedWriter) Write([]byte) (int, error) { return 0, w.err }
