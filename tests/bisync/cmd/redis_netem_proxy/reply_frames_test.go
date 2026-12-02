package main

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"math/rand"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestProxyForwardsCompositeAndNullResponses(t *testing.T) {
	mapping := parseRewriteMap(" node:1 = proxy:2 , ,")
	const input = "*7\r\n+node:1\r\n:-7\r\n$-1\r\n*-1\r\n$0\r\n\r\n-ASK 2 node:1\r\n*1\r\n$6\r\nnode:1\r\n"
	const want = "*7\r\n+proxy:2\r\n:-7\r\n$-1\r\n*-1\r\n$0\r\n\r\n-ASK 2 proxy:2\r\n*1\r\n$7\r\nproxy:2\r\n"
	r := bufio.NewReader(iotest.OneByteReader(strings.NewReader(input)))
	v, err := readRESP(r)
	require.NoError(t, err)
	var out bytes.Buffer
	w := bufio.NewWriter(&out)
	require.NoError(t, writeRESP(w, rewriteRESP(v, mapping)))
	require.NoError(t, w.Flush())
	require.Equal(t, want, out.String())
	_, err = readRESP(r)
	require.ErrorIs(t, err, io.EOF)
	for _, bad := range []string{"\r\n", "+OK\n", ":x\r\n", "$\r\n", "$x\r\n", "$1\r\nx!!", "*x\r\n", "*1\r\n:", "?\r\n"} {
		_, err = readRESP(bufio.NewReader(strings.NewReader(bad)))
		require.Error(t, err, "%q", bad)
	}
}

func TestSimulationDelayAndAddressMap(t *testing.T) {
	s := &delaySampler{latency: 3 * time.Millisecond, jitter: 5 * time.Millisecond, rng: rand.New(rand.NewSource(7))}
	var zero, positive bool
	for i := 0; i < 80; i++ {
		delay := s.next()
		require.GreaterOrEqual(t, delay, time.Duration(0))
		require.LessOrEqual(t, delay, 8*time.Millisecond)
		if delay == 0 {
			zero = true
		} else {
			positive = true
		}
	}
	require.True(t, zero)
	require.True(t, positive)
	for _, tc := range []struct{ mapping, want string }{{"alias:7001", "alias:7001"}, {"missing-port", "primary:6379"}, {"alias:bad", "primary:6379"}} {
		node := respArray{Values: []respValue{respSimpleString{"primary"}, respInteger{6379}}}
		slots := respArray{Values: []respValue{respArray{Values: []respValue{respInteger{0}, respInteger{16383}, node}}}}
		r := rewriteRESP(slots, map[string]string{"primary:6379": tc.mapping}).(respArray)
		got := r.Values[0].(respArray).Values[2].(respArray).Values
		require.Equal(t, tc.want, fmt.Sprintf("%s:%d", got[0].(respSimpleString).Value, got[1].(respInteger).Value))
	}
}
