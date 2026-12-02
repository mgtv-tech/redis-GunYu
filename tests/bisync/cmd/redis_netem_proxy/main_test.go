package main

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRewriteErrorPayload(t *testing.T) {
	mapping := map[string]string{
		"127.0.0.1:7000": "127.0.0.1:17000",
	}
	got := rewriteErrorPayload("MOVED 1234 127.0.0.1:7000", mapping)
	if got != "MOVED 1234 127.0.0.1:17000" {
		t.Fatalf("unexpected MOVED rewrite: %q", got)
	}
}

func TestRewriteClusterSlots(t *testing.T) {
	mapping := map[string]string{
		"127.0.0.1:7000": "127.0.0.1:17000",
		"127.0.0.1:7001": "127.0.0.1:17001",
	}
	input := respArray{
		Values: []respValue{
			respArray{
				Values: []respValue{
					respInteger{Value: 0},
					respInteger{Value: 8191},
					respArray{Values: []respValue{
						respBulkString{Value: []byte("127.0.0.1")},
						respInteger{Value: 7000},
						respBulkString{Value: []byte("node-a")},
					}},
					respArray{Values: []respValue{
						respBulkString{Value: []byte("127.0.0.1")},
						respInteger{Value: 7001},
						respBulkString{Value: []byte("node-b")},
					}},
				},
			},
		},
	}

	got := rewriteRESP(input, mapping).(respArray)
	slot := got.Values[0].(respArray)
	first := slot.Values[2].(respArray)
	second := slot.Values[3].(respArray)

	host, _ := respString(first.Values[0])
	port, _ := respInt(first.Values[1])
	if host != "127.0.0.1" || port != 17000 {
		t.Fatalf("unexpected first node rewrite: host=%s port=%d", host, port)
	}

	host, _ = respString(second.Values[0])
	port, _ = respInt(second.Values[1])
	if host != "127.0.0.1" || port != 17001 {
		t.Fatalf("unexpected second node rewrite: host=%s port=%d", host, port)
	}
}

func TestRESPStreamPreservesFramesThroughRewrite(t *testing.T) {
	t.Run("short_reads", func(t *testing.T) {
		const input = "-MOVED 1234 127.0.0.1:7000\r\n$3\r\na\x00b\r\n"
		const want = "-MOVED 1234 127.0.0.1:17000\r\n$3\r\na\x00b\r\n"
		reader := bufio.NewReader(iotest.OneByteReader(strings.NewReader(input)))
		var output bytes.Buffer
		writer := bufio.NewWriter(&output)
		mapping := map[string]string{"127.0.0.1:7000": "127.0.0.1:17000"}
		for i := 0; i < 2; i++ {
			frame, err := readRESP(reader)
			require.NoError(t, err, "frame %d", i+1)
			require.NoError(t, writeRESP(writer, rewriteRESP(frame, mapping)), "frame %d", i+1)
		}
		require.NoError(t, writer.Flush())
		require.Equal(t, []byte(want), output.Bytes())
		_, err := readRESP(reader)
		require.ErrorIs(t, err, io.EOF)
	})
	t.Run("truncated_bulk", func(t *testing.T) {
		reader := bufio.NewReader(iotest.OneByteReader(strings.NewReader("$5\r\nabc")))
		_, err := readRESP(reader)
		require.Error(t, err)
	})
}

func openHalfCloseProxy(t *testing.T) (client, upstream *net.TCPConn, proxyDone <-chan struct{}, deadline time.Time) {
	t.Helper()
	deadline = time.Now().Add(5 * time.Second)
	listen := func() *net.TCPListener {
		t.Helper()
		l, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
		require.NoError(t, err)
		t.Cleanup(func() { l.Close() })
		require.NoError(t, l.SetDeadline(deadline))
		return l
	}
	down, up := listen(), listen()
	client, err := net.DialTCP("tcp4", nil, down.Addr().(*net.TCPAddr))
	require.NoError(t, err)
	t.Cleanup(func() { client.Close() })
	require.NoError(t, client.SetDeadline(deadline))
	downstream, err := down.AcceptTCP()
	require.NoError(t, err)
	t.Cleanup(func() { downstream.Close() })
	require.NoError(t, downstream.SetDeadline(deadline))
	done := make(chan struct{})
	go func() {
		defer close(done)
		handleClient(downstream, proxyConfig{upstream: up.Addr().String()}, 1)
	}()
	t.Cleanup(func() {
		client.Close()
		downstream.Close()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("proxy did not exit during cleanup")
		}
	})
	upstream, err = up.AcceptTCP()
	require.NoError(t, err)
	t.Cleanup(func() { upstream.Close() })
	require.NoError(t, upstream.SetDeadline(deadline))
	return client, upstream, done, deadline
}

func TestProxyTCPHalfCloseDeliversFinalReply(t *testing.T) {
	waitProxy := func(t *testing.T, done <-chan struct{}, deadline time.Time) {
		t.Helper()
		select {
		case <-done:
			t.Log("proxyDone")
		case <-time.After(time.Until(deadline)):
			t.Error("proxy did not exit by deadline")
		}
	}
	t.Run("round_trip_control", func(t *testing.T) {
		client, upstream, done, deadline := openHalfCloseProxy(t)
		const ping = "*1\r\n$4\r\nPING\r\n"
		const pong = "+PONG\r\n"
		n, err := io.WriteString(client, ping)
		require.NoError(t, err)
		require.Equal(t, len(ping), n)
		query := make([]byte, len(ping))
		_, err = io.ReadFull(upstream, query)
		require.NoError(t, err)
		require.Equal(t, ping, string(query))
		n, err = io.WriteString(upstream, pong)
		require.NoError(t, err)
		require.Equal(t, len(pong), n)
		reply := make([]byte, len(pong))
		_, err = io.ReadFull(client, reply)
		require.NoError(t, err)
		require.Equal(t, pong, string(reply))
		t.Logf("upstream request=%q client reply=%q", query, reply)
		require.NoError(t, client.Close())
		require.NoError(t, upstream.Close())
		waitProxy(t, done, deadline)
	})
	t.Run("reply_after_client_close_write", func(t *testing.T) {
		client, upstream, done, deadline := openHalfCloseProxy(t)
		const query = "*2\r\n$4\r\nECHO\r\n$3\r\na\x00b\r\n"
		const final = "$3\r\na\x00b\r\n"
		type requestResult struct {
			bytes []byte
			err   error
		}
		type replyResult struct {
			n                  int
			writeErr, closeErr error
		}
		upstreamSawEOF := make(chan requestResult, 1)
		allowReply := make(chan struct{})
		var once sync.Once
		release := func() { once.Do(func() { close(allowReply) }) }
		replied := make(chan replyResult, 1)
		workerDone := make(chan struct{})
		go func() {
			defer close(workerDone)
			query, err := io.ReadAll(upstream)
			upstreamSawEOF <- requestResult{query, err}
			<-allowReply
			n, err := io.WriteString(upstream, final)
			replied <- replyResult{n, err, upstream.CloseWrite()}
		}()
		t.Cleanup(func() {
			release()
			upstream.Close()
			select {
			case <-workerDone:
			case <-time.After(5 * time.Second):
				t.Error("upstream worker did not exit during cleanup")
			}
		})
		n, err := io.WriteString(client, query)
		t.Logf("client wrote request n=%d err=%v", n, err)
		require.NoError(t, err)
		require.Equal(t, len(query), n)
		err = client.CloseWrite()
		t.Logf("client CloseWrite err=%v", err)
		require.NoError(t, err)
		select {
		case result := <-upstreamSawEOF:
			t.Logf("upstream ReadAll request=%q err=%v", result.bytes, result.err)
			require.NoError(t, result.err)
			require.Equal(t, query, string(result.bytes))
		case <-time.After(time.Until(deadline)):
			t.Fatal("upstream did not see request EOF by deadline")
		}
		require.NoError(t, client.SetReadDeadline(time.Now().Add(500*time.Millisecond)))
		var probe [1]byte
		n, err = client.Read(probe[:])
		t.Logf("client probe with upstream reply held: n=%d bytes=%q err=%T %v", n, probe[:n], err, err)
		var netErr net.Error
		if n != 0 || !errors.As(err, &netErr) || !netErr.Timeout() {
			t.Errorf("client should remain readable until upstream replies: want timeout, got n=%d err=%v", n, err)
		}
		require.NoError(t, client.SetReadDeadline(deadline))
		release()
		select {
		case result := <-replied:
			t.Logf("upstream final reply write n=%d err=%v CloseWrite err=%v", result.n, result.writeErr, result.closeErr)
			if result.n != len(final) || result.writeErr != nil || result.closeErr != nil {
				t.Errorf("upstream failed to finish reply %q", final)
			}
		case <-time.After(time.Until(deadline)):
			t.Fatal("upstream did not finish final reply by deadline")
		}
		reply := make([]byte, len(final))
		n, err = io.ReadFull(client, reply)
		t.Logf("client final reply n=%d bytes=%q err=%v", n, reply[:n], err)
		if err != nil || string(reply[:n]) != final {
			t.Errorf("want final reply %q, got %q, err=%v", final, reply[:n], err)
		}
		n, err = client.Read(probe[:])
		t.Logf("client after final frame n=%d err=%v", n, err)
		require.Zero(t, n)
		require.ErrorIs(t, err, io.EOF)
		waitProxy(t, done, deadline)
	})
}

func TestProxyExitsWhenUpstreamClosesFirst(t *testing.T) {
	client, upstream, done, deadline := openHalfCloseProxy(t)
	require.NoError(t, upstream.Close())
	var buf [1]byte
	n, err := client.Read(buf[:])
	require.Zero(t, n)
	require.ErrorIs(t, err, io.EOF)
	// Keep the client write side open until the proxy has joined the request copier.
	select {
	case <-done:
	case <-time.After(time.Until(deadline)):
		t.Fatal("proxy waited for more requests after upstream closed")
	}
}
