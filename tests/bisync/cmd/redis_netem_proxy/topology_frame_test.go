package main

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestProxyRejectsIncompleteFramesAndPreservesUnmappedReplies(t *testing.T) {
	for _, wire := range []string{"\r\n", "?42\r\n", ":oops\r\n", "$wrong\r\n", "$3\r\nx", "$1\r\nx!!", "*x\r\n", "*2\r\n+a\r\n", ":42\n"} {
		_, err := readRESP(bufio.NewReader(strings.NewReader(wire)))
		require.Error(t, err, wire)
	}
	mapping := map[string]string{"host:7000": "bad-address"}
	for _, wire := range []string{"*1\r\n$-1\r\n", "*1\r\n*2\r\n:0\r\n:99\r\n", "*1\r\n*3\r\n:0\r\n:99\r\n*2\r\n+host\r\n:7000\r\n", "*1\r\n*3\r\n:0\r\n:99\r\n*2\r\n$-1\r\n:7000\r\n", "*1\r\n*3\r\n:0\r\n:99\r\n*2\r\n+host\r\n+bad\r\n"} {
		v, err := readRESP(bufio.NewReader(strings.NewReader(wire)))
		require.NoError(t, err)
		rewritten := rewriteRESP(v, mapping)
		var out bytes.Buffer
		w := bufio.NewWriter(&out)
		require.NoError(t, writeRESP(w, rewritten))
		require.NoError(t, w.Flush())
		require.Equal(t, wire, out.String())
	}
}

type proxyStream struct {
	net.Conn
	input io.Reader
	write func([]byte) (int, error)
	fin   error
}

func (c proxyStream) Read(p []byte) (int, error)  { return c.input.Read(p) }
func (c proxyStream) Write(p []byte) (int, error) { return c.write(p) }
func (c proxyStream) CloseWrite() error           { return c.fin }
func TestDelayProxyPropagatesFirstPartialWriteFailure(t *testing.T) {
	fail := errors.New("client stopped reading")
	for _, wire := range []string{"abc", "+OK\r\n", "$9000\r\n" + strings.Repeat("a", 9000) + "\r\n"} {
		var accepted bytes.Buffer
		src := proxyStream{input: strings.NewReader(wire)}
		dst := proxyStream{write: func(b []byte) (int, error) { n := len(b) / 2; accepted.Write(b[:n]); return n, fail }}
		delay := &delaySampler{latency: time.Millisecond}
		var err error
		if wire == "abc" {
			err = copyRawWithDelay(dst, src, delay)
		} else {
			err = copyRedisReplies(dst, src, delay, nil)
		}
		require.ErrorIs(t, err, fail)
		require.Positive(t, accepted.Len())
		require.Less(t, accepted.Len(), len(wire))
		require.True(t, strings.HasPrefix(wire, accepted.String()))
	}
	dst := proxyStream{fin: fail}
	require.ErrorIs(t, copyRawWithDelay(dst, proxyStream{input: strings.NewReader("")}, &delaySampler{}), fail)
	for _, v := range []respValue{respBulkString{Value: []byte("abc")}, respArray{Values: []respValue{respSimpleString{Value: "more than a byte"}}}} {
		for _, capacity := range []int{1, 4} {
			w := bufio.NewWriterSize(proxyStream{write: func([]byte) (int, error) { return 0, fail }}, capacity)
			require.ErrorIs(t, writeRESP(w, v), fail)
		}
	}
}
func TestProxyLeavesNonSlotArraysAndNonRedirectErrorsIntact(t *testing.T) {
	mapping := map[string]string{"target:7": "proxy:8"}
	for _, wire := range []string{"-ERR forbidden\r\n", "-ASK 10 other:7\r\n", "*0\r\n", "*-1\r\n", "*1\r\n*3\r\n+first\r\n:1\r\n*0\r\n", "*1\r\n*3\r\n:0\r\n+last\r\n*0\r\n", "*1\r\n*3\r\n:0\r\n:1\r\n*0\r\n", "*1\r\n*3\r\n:0\r\n:1\r\n*2\r\n:11\r\n:7\r\n"} {
		v, err := readRESP(bufio.NewReader(strings.NewReader(wire)))
		require.NoError(t, err)
		require.Equal(t, v, rewriteRESP(v, mapping))
	}
}
