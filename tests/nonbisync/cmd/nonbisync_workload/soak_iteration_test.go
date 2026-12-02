package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/stretchr/testify/require"
)

func TestSoakIterationTransactionAndScript(t *testing.T) {
	s := miniredis.RunT(t)
	w, err := newClusterWriter([]string{s.Addr()})
	require.NoError(t, err)
	defer w.close()
	for seq := 0; seq < 3; seq++ {
		require.NoError(t, runSoakIteration(w, "writes", 1, 16, 2, 2, 2, 2, seq))
	}
	v, err := s.Get("writes:stable:soak:00:counter")
	require.NoError(t, err)
	require.Equal(t, "6", v)
	list, err := s.List("writes:stable:soak:00:list")
	require.NoError(t, err)
	require.Equal(t, []string{"item:000000", "item:000001", "item:000002"}, list)
	require.Equal(t, "1", s.HGet("writes:stable:txn:{txn-0002}:000002:hash", "counter"))
	v, err = s.Get("writes:stable:script:000002:eval")
	require.NoError(t, err)
	require.Equal(t, "eval:000002", v)
	stats := w.stats.snapshot()
	require.Equal(t, 3, stats.Iterations)
	require.Equal(t, 2, stats.Commands["exec"])
	require.Equal(t, 2, stats.Commands["eval"])
	require.Zero(t, stats.TransientRetries)
	require.NoError(t, runRich(w, "rich", 1, 17))
	v, err = s.Get("rich:stable:script:000000:eval")
	require.NoError(t, err)
	require.Equal(t, "eval:000000", v)
	// Reject opening an additional writer before any worker starts.
	bad := miniredis.RunT(t)
	addr := bad.Addr()
	bad.Close()
	require.Error(t, runSoakConcurrent(w, []string{addr}, "cancel", time.Hour, 1, 16, 0, 0, 0, 0, 0, 0, 2))
	require.False(t, s.Exists("cancel:stable:soak:00:counter"))
}

func TestWorkloadCommandReport(t *testing.T) {
	s := miniredis.RunT(t)
	base := []string{"-addrs", s.Addr()}

	var stdout, stderr bytes.Buffer
	require.Equal(t, 2, run(nil, io.Discard, &stderr))
	require.Contains(t, stderr.String(), "required")
	require.Zero(t, run([]string{"-h"}, io.Discard, &stderr))
	require.Equal(t, 1, run(append(base, "-prefix", "invalid", "-scenario", "bad"), io.Discard, &stderr))
	require.Contains(t, stderr.String(), "unsupported scenario")
	for _, workers := range []string{"1", "2"} {
		report := filepath.Join(t.TempDir(), "report.json")
		// Nonzero duration admits workers; a throttle longer than the duration
		// bounds each worker to a single iteration regardless of Redis speed.
		args := append(base, "-scenario", "soak", "-duration", "120ms", "-throttle", "130ms", "-workers", workers, "-key-space", "1", "-txn-every", "1", "-target-qps", "100000", "-prefix", "cli"+workers, "-report-json", report)
		stdout.Reset()
		stderr.Reset()
		require.Zero(t, run(args, &stdout, &stderr), stderr.String())
		raw, err := os.ReadFile(report)
		require.NoError(t, err)
		require.JSONEq(t, string(raw), stdout.String())
		var result workloadSummary
		require.NoError(t, json.Unmarshal(raw, &result))
		require.Equal(t, "soak", result.Scenario)
		require.False(t, result.FinishedAt.Before(result.StartedAt))

		require.Positive(t, result.Writer.Iterations)
		require.Equal(t, result.Writer.Iterations, result.Writer.Commands["exec"])
		require.Equal(t, "1", s.HGet("cli"+workers+":stable:txn:{txn-0000}:000000:hash", "counter"))
	}
}

func TestRejectedTransactionCancelsWorkers(t *testing.T) {
	s := miniredis.RunT(t)
	w, err := newClusterWriter([]string{s.Addr()})
	require.NoError(t, err)
	defer w.close()
	blocked := []string{"cancel:stable:txn:{txn-0000}:000000:hash", "cancel:stable:txn:{txn-0001}:000001:hash"}
	for _, k := range blocked {
		require.NoError(t, s.Set(k, "existing"))
	}
	err = runSoakConcurrent(w, []string{s.Addr()}, "cancel", 3*time.Second, 1, 16, 0, 0, 0, 1, 1, 0, 2)
	require.ErrorContains(t, err, "WRONGTYPE")
	for _, k := range blocked {
		v, err := s.Get(k)
		require.NoError(t, err)
		require.Equal(t, "existing", v)
	}
	require.False(t, s.Exists("cancel:stable:txn:{txn-0002}:000002:string"))
	require.False(t, s.Exists("cancel:stable:script:000000:eval"))
	require.Zero(t, w.stats.snapshot().Iterations)
	require.Zero(t, w.stats.snapshot().Commands["exec"])
}

func TestWorkloadStopsAtFirstUnacknowledgedCommand(t *testing.T) {
	failure := errors.New("target closed the request")
	for _, tc := range []struct {
		name, commands string
		run            func(*clusterWriter) error
	}{
		{"soak", "set incrby hset rpush ltrim sadd zadd zremrangebyrank xadd set set del set set set set hset rpush sadd zadd set set persist", func(w *clusterWriter) error { return runSoakIteration(w, "prefix", 1, 16, 1, 1, 0, 0, 0) }},
		{"rich", "set incrby hset rpush sadd zadd xadd xadd set del set set set set hset rpush sadd zadd set set persist", func(w *clusterWriter) error { return runRich(w, "prefix", 1, 16) }},
	} {
		commands := strings.Fields(tc.commands)
		for i, cmd := range commands {
			t.Run(fmt.Sprintf("%s/%02d_%s", tc.name, i, cmd), func(t *testing.T) {
				// Inject the transport error at one boundary. Only earlier requests
				// may appear in the success counts, including repeated commands.
				cli := &scriptedWorkloadRedis{replies: make([]workloadReply, i+1)}
				cli.replies[i].err = failure
				stats := &sideRuntime{commands: map[string]int{}, keys: map[string]struct{}{}}
				w := &clusterWriter{cli: cli, stats: stats}
				require.ErrorIs(t, tc.run(w), failure)
				expected := make(map[string]int)
				for _, c := range commands[:i] {
					expected[c]++
				}
				require.Len(t, cli.calls, i+1)
				for j, call := range cli.calls {
					require.Equal(t, commands[j], call.command)
				}
				report := stats.snapshot()
				require.Equal(t, expected, report.Commands)
				require.Zero(t, report.Iterations)
				require.Zero(t, report.TransientRetries)
			})
		}
	}
}

func TestReportWriteFailureAfterAcceptedWorkload(t *testing.T) {
	store := miniredis.RunT(t)

	args := []string{"-addrs", store.Addr(), "-scenario", "rich", "-key-space", "1", "-prefix", "quality", "-big-string-bytes", "16"}
	var out, errOut bytes.Buffer
	require.Equal(t, 2, run(append(args, "-key-space", "0"), &out, &errOut))
	require.Empty(t, store.Keys())
	errOut.Reset()
	require.Equal(t, 1, run(append(args, "-report-json", t.TempDir()), &out, &errOut))
	require.Contains(t, errOut.String(), "write summary failed")
	require.Empty(t, out.String())
	v, err := store.Get("quality:stable:rich:0000:string")
	require.NoError(t, err)
	require.Equal(t, "alpha:0000", v)
}

func TestWorkloadCLIReturnsRejectedCommand(t *testing.T) {
	s := miniredis.RunT(t)
	s.Server().SetPreHook(func(p *server.Peer, command string, args ...string) bool {
		if strings.EqualFold(command, "EVAL") {
			p.WriteError("ERR workload write rejected")
			return true
		}
		return false
	})
	var out, stderr bytes.Buffer
	args := []string{"-addrs", s.Addr(), "-script-every", "1", "-scenario", "soak", "-duration", "2s", "-workers", "2", "-prefix", "reject"}
	require.Equal(t, 1, run(args, &out, &stderr))
	require.Contains(t, stderr.String(), "workload write rejected")
	require.Empty(t, out.String())
}
