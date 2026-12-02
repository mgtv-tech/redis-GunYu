package syncer

import (
	"context"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/proto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type syncMetaTestChannel struct {
	Channel
	start        StartPoint
	runID        string
	valid        bool
	startIDs     [][]string
	validOffsets []Offset
	runChanges   []string
}

func (c *syncMetaTestChannel) StartPoint(ids []string) (StartPoint, error) {
	c.startIDs = append(c.startIDs, append([]string(nil), ids...))
	return c.start, nil
}

func (c *syncMetaTestChannel) IsValidOffset(offset Offset) bool {
	c.validOffsets = append(c.validOffsets, offset)
	return c.valid
}

func (c *syncMetaTestChannel) RunId() string { return c.runID }

func (c *syncMetaTestChannel) DelRunId(id string) error {
	c.runChanges = append(c.runChanges, "delete "+id)
	return nil
}

func (c *syncMetaTestChannel) SetRunId(id string) error {
	c.runChanges = append(c.runChanges, "set "+id)
	c.runID = id
	return nil
}

type syncMetaTestOutput struct {
	Output
	start     StartPoint
	startIDs  [][]string
	setRunIDs []string
}

func (o *syncMetaTestOutput) StartPoint(_ context.Context, ids []string) (StartPoint, error) {
	o.startIDs = append(o.startIDs, append([]string(nil), ids...))
	return o.start, nil
}

func (o *syncMetaTestOutput) SetRunId(_ context.Context, id string) error {
	o.setRunIDs = append(o.setRunIDs, id)
	return nil
}

func serveSyncMetaTestSource(ln *net.TCPListener, psyncReply string) ([][]string, error) {
	conn, err := ln.Accept()
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return nil, err
	}

	const info = "master_replid:r1\r\nmaster_replid2:r0\r\n"
	replies := []string{"+PONG\r\n", fmt.Sprintf("$%d\r\n%s\r\n", len(info), info), "+OK\r\n", "+OK\r\n", psyncReply}
	reader := proto.NewReader(conn, 4096)
	requests := make([][]string, 0, len(replies))
	for i, reply := range replies {
		request, err := common.Strings(reader.ReadReply())
		if err != nil {
			return requests, fmt.Errorf("read request %d: %w", i+1, err)
		}
		requests = append(requests, request)
		if _, err := io.WriteString(conn, reply); err != nil {
			return requests, fmt.Errorf("reply to request %d: %w", i+1, err)
		}
	}
	return requests, nil
}

func TestRedisInputSelectsResumeSource(t *testing.T) {
	local := StartPoint{RunId: "r1", Offset: 200}
	output := StartPoint{RunId: "r1", Offset: 150}
	initial := StartPoint{RunId: "?", Offset: -1}
	tests := []struct {
		name           string
		local, output  StartPoint
		oldRunID       string
		valid          bool
		wantPSync      []string
		reply          string
		wantFull       bool
		wantRDBSize    int64
		wantLocal      StartPoint
		wantOutput     StartPoint
		wantChecks     []Offset
		wantRunChanges []string
	}{
		{
			name: "local_cache", local: local, output: output, oldRunID: "r1", valid: true,
			wantPSync: []string{"psync", "r1", "201"}, reply: "+CONTINUE r1\r\n",
			wantLocal: local, wantOutput: output,
			wantChecks: []Offset{{RunId: "r1", Offset: 150}}, wantRunChanges: []string{"set r1"},
		},
		{
			name: "output_fallback", local: local, output: output, oldRunID: "r1",
			wantPSync: []string{"psync", "r1", "151"}, reply: "+CONTINUE r1\r\n",
			wantLocal: output, wantOutput: output,
			wantChecks: []Offset{{RunId: "r1", Offset: 150}}, wantRunChanges: []string{"delete r1", "set r1"},
		},
		{
			name: "full_sync", local: initial, output: initial, oldRunID: "stale",
			wantPSync: []string{"psync", "?", "-1"}, reply: "+FULLRESYNC r1 200\r\n$5\r\nhello",
			wantFull: true, wantRDBSize: 5, wantLocal: local, wantOutput: StartPoint{RunId: "r1", Offset: 195},
			wantRunChanges: []string{"delete stale", "set r1"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
			require.NoError(t, err)
			t.Cleanup(func() { _ = ln.Close() })
			require.NoError(t, ln.SetDeadline(time.Now().Add(5*time.Second)))

			listenPort := strconv.Itoa(config.GetSyncerConfig().Server.ListenPort)
			wantRequests := [][]string{
				{"ping"},
				{"info", "replication"},
				{"replconf", "listening-port", listenPort},
				{"replconf", "capa", "psync2"},
				tc.wantPSync,
			}
			var requests [][]string
			done := make(chan error, 1)
			go func() {
				got, err := serveSyncMetaTestSource(ln, tc.reply)
				requests = got
				done <- err
			}()
			t.Cleanup(func() {
				assert.NoError(t, <-done, "scripted Redis source")
				assert.Equal(t, wantRequests, requests, "replication requests in wire order")
			})

			cfg := config.RedisConfig{Type: config.RedisTypeStandalone, Addresses: config.SliceString{ln.Addr().String()}}
			ch := &syncMetaTestChannel{start: tc.local, runID: tc.oldRunID, valid: tc.valid}
			out := &syncMetaTestOutput{start: tc.output}
			input := NewRedisInput(cfg)
			t.Cleanup(func() { _ = input.Stop() })
			input.SetChannel(ch)
			input.SetOutput(out)
			source, err := redis.NewStandaloneRedis(cfg)
			require.NoError(t, err)
			t.Cleanup(func() { _ = source.Close() })

			full, rdbSize, localSP, outputSP, err := input.syncMeta(context.Background(), source)
			require.NoError(t, err)
			assert.Equal(t, tc.wantFull, full, "full sync")
			assert.Equal(t, tc.wantRDBSize, rdbSize, "RDB size")
			assert.Equal(t, tc.wantLocal, localSP, "local start point")
			assert.Equal(t, tc.wantOutput, outputSP, "output start point")
			assert.Equal(t, [][]string{{"r1", "r0"}}, ch.startIDs, "channel StartPoint arguments")
			assert.Equal(t, [][]string{{"r1", "r0"}}, out.startIDs, "output StartPoint arguments")
			assert.Equal(t, tc.wantChecks, ch.validOffsets, "channel IsValidOffset arguments")
			assert.Equal(t, tc.wantRunChanges, ch.runChanges, "channel run ID changes in order")
			assert.Equal(t, []string{"r1"}, out.setRunIDs, "output run ID updates")
			if tc.wantFull {
				body := make([]byte, tc.wantRDBSize)
				_, err := io.ReadFull(source.Client().BufioReader(), body)
				require.NoError(t, err)
				assert.Equal(t, "hello", string(body), "RDB body left unread by syncMeta")
			}
		})
	}
}

func TestPSyncStopsAtRejectedNegotiationStep(t *testing.T) {
	for _, stage := range []string{"listening-port", "capa", "psync"} {
		for _, failure := range []string{"error", "unexpected reply"} {
			t.Run(stage+"/"+failure, func(t *testing.T) {
				source := miniredis.RunT(t)
				var attempts atomic.Int32
				source.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
					name := strings.ToLower(cmd)
					if name == "replconf" {
						name = strings.ToLower(args[0])
					} else if name != "psync" {
						return false
					}
					attempts.Add(1)
					if name != stage {
						p.WriteInline("OK")
						return true
					}
					if failure == "error" {
						p.WriteError("ERR negotiation rejected")
					} else {
						p.WriteInline("UNAVAILABLE")
					}
					return true
				})
				cfg := config.RedisConfig{Type: config.RedisTypeStandalone, Addresses: []string{source.Addr()}}
				conn, err := redis.NewStandaloneRedis(cfg)
				require.NoError(t, err)
				defer conn.Close()
				ri := NewRedisInput(cfg)
				defer ri.Stop()
				_, full, _, err := ri.pSync(conn, Offset{RunId: "existing", Offset: 42})
				require.Error(t, err)
				require.False(t, full)
				expected := map[string]int32{"listening-port": 1, "capa": 2, "psync": 3}
				require.Equal(t, expected[stage], attempts.Load())
				require.Empty(t, ri.RunIds())
			})
		}
	}
}
