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

func TestBothSoakWritersCommitOnce(t *testing.T) {
	a, b := miniredis.RunT(t), miniredis.RunT(t)
	l, err := newClusterWriter("left", a.Addr())
	require.NoError(t, err)
	defer l.close()
	r, err := newClusterWriter("right", b.Addr())
	require.NoError(t, err)
	defer r.close()
	for seq := 0; seq < 4; seq++ {
		require.NoError(t, runSoakIteration(l, r, "writes", 1, 16, 1, 1, 1, seq))
	}
	for _, side := range []struct {
		w        *clusterWriter
		s, other *miniredis.Miniredis
		want     string
	}{{l, a, b, "4"}, {r, b, a, "6"}} {
		base := "writes:stable:soak:" + side.w.name + ":00"
		v, err := side.s.Get(base + ":counter")
		require.NoError(t, err)
		require.Equal(t, side.want, v)
		require.False(t, side.other.Exists(base+":counter"))
		txn := fmt.Sprintf("writes:stable:txn:{txn-%s-0001}:000001", side.w.name)
		require.Equal(t, "1", side.s.HGet(txn+":hash", "counter"))
		list, err := side.s.List(txn + ":list")
		require.NoError(t, err)
		require.Equal(t, []string{"txn-item:000001"}, list)
		stats := side.w.stats.snapshot()
		require.Equal(t, 2, stats.Iterations)
		require.Equal(t, 2, stats.Commands["exec"])
		require.Zero(t, stats.TransientRetries)
	}
	require.NoError(t, runStructures(l, r, "objects", 17, 129, 257, 257, 129))
	fields, err := a.HKeys("objects:structures:left:big-hash")
	require.NoError(t, err)
	require.Len(t, fields, 129)
	vals, err := b.List("objects:structures:right:big-list")
	require.NoError(t, err)
	require.Len(t, vals, 257)
	require.Equal(t, "item:00256", vals[256])
	bad := miniredis.RunT(t)
	addr := bad.Addr()
	bad.Close()
	require.Error(t, runSoakConcurrent(l, r, a.Addr(), addr, "cancel", time.Hour, 1, 16, 0, 0, 0, 0, 0, 2))
	require.False(t, a.Exists("cancel:stable:soak:left:00:counter"))
}

func TestWorkloadCommandReport(t *testing.T) {
	s := miniredis.RunT(t)
	right := miniredis.RunT(t)
	base := []string{"-left-addrs", s.Addr(), "-right-addrs", right.Addr()}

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

		n := result.Sides["left"].Iterations + result.Sides["right"].Iterations
		require.Positive(t, n)
		for side, stats := range result.Sides {
			require.Equal(t, stats.Iterations, stats.Commands["exec"])
			if stats.Iterations > 0 {
				target := s
				if side == "right" {
					target = right
				}
				require.Equal(t, "1", target.HGet("cli"+workers+":stable:txn:{txn-"+side+"-0000}:000000:hash", "counter"))
			}
		}
	}
}

func TestRejectedTransactionCancelsWorkers(t *testing.T) {
	left, right := miniredis.RunT(t), miniredis.RunT(t)
	l, err := newClusterWriter("left", left.Addr())
	require.NoError(t, err)
	defer l.close()
	r, err := newClusterWriter("right", right.Addr())
	require.NoError(t, err)
	defer r.close()
	stores := map[string]*miniredis.Miniredis{"left": left, "right": right}
	for side, store := range stores {
		require.NoError(t, store.Set("cancel:stable:txn:{txn-"+side+"-0000}:000000:hash", "existing"))
	}
	err = runSoakConcurrent(l, r, left.Addr(), right.Addr(), "cancel", 3*time.Second, 1, 16, 0, 0, 0, 1, 0, 2)
	require.ErrorContains(t, err, "WRONGTYPE")
	for side, store := range stores {
		v, err := store.Get("cancel:stable:txn:{txn-" + side + "-0000}:000000:hash")
		require.NoError(t, err)
		require.Equal(t, "existing", v)
		require.False(t, store.Exists("cancel:stable:txn:{txn-"+side+"-0001}:000001:string"))
	}
	require.Zero(t, l.stats.snapshot().Iterations+r.stats.snapshot().Iterations)
	require.Zero(t, l.stats.snapshot().Commands["exec"]+r.stats.snapshot().Commands["exec"])
}

func TestWorkloadStopsAtFirstUnacknowledgedCommand(t *testing.T) {
	failure := errors.New("target closed the request")
	for _, tc := range []struct {
		name, commands string
		run            func(*clusterWriter) error
	}{
		{"soak", "set incrby hset rpush ltrim sadd zadd zremrangebyrank set set del set set set set hset rpush sadd zadd set set persist xadd", func(w *clusterWriter) error { return runSoakIteration(w, nil, "prefix", 1, 16, 1, 1, 0, 0) }},
		{"structures", "set set hset hset rpush rpush sadd sadd zadd zadd set del", func(w *clusterWriter) error { return runStructures(w, nil, "prefix", 8, 1, 1, 1, 1) }},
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
	other := miniredis.RunT(t)
	args := []string{"-left-addrs", store.Addr(), "-right-addrs", other.Addr(), "-scenario", "structures", "-big-hash-fields", "1", "-big-set-members", "1", "-big-list-items", "1", "-big-zset-members", "1", "-prefix", "quality", "-big-string-bytes", "16"}
	var out, errOut bytes.Buffer
	require.Equal(t, 2, run(append(args, "-key-space", "0"), &out, &errOut))
	require.Empty(t, store.Keys())
	errOut.Reset()
	require.Equal(t, 1, run(append(args, "-report-json", t.TempDir()), &out, &errOut))
	require.Contains(t, errOut.String(), "write summary failed")
	require.Empty(t, out.String())
	v, err := store.Get("quality:structures:left:string")
	require.NoError(t, err)
	require.Equal(t, "plain-left", v)
}

func TestWorkloadCLIReturnsRejectedCommand(t *testing.T) {
	s := miniredis.RunT(t)
	s.Server().SetPreHook(func(p *server.Peer, command string, args ...string) bool {
		if strings.EqualFold(command, "INCRBY") {
			p.WriteError("ERR workload write rejected")
			return true
		}
		return false
	})
	var out, stderr bytes.Buffer
	args := []string{"-left-addrs", s.Addr(), "-right-addrs", s.Addr(), "-scenario", "soak", "-duration", "2s", "-workers", "2", "-prefix", "reject"}
	require.Equal(t, 1, run(args, &out, &stderr))
	require.Contains(t, stderr.String(), "workload write rejected")
	require.Empty(t, out.String())
}
