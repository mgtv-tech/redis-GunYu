package main

import (
	"bytes"
	"flag"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/stretchr/testify/require"
)

func TestCompareSnapshotDifferences(t *testing.T) {
	if os.Getenv("GUNYU_COMPARE_CHILD") == "1" {
		for i, v := range os.Args {
			if v == "--" {
				os.Args = append([]string{os.Args[0]}, os.Args[i+1:]...)
				flag.CommandLine = flag.NewFlagSet("compare", flag.ExitOnError)
				main()
				return
			}
		}
		t.Fatal("missing CLI args")
	}
	left, right := miniredis.RunT(t), miniredis.RunT(t)
	seed := func(s *miniredis.Miniredis) {
		require.NoError(t, s.Set("p:str", "a\x00b"))
		s.HSet("p:hash", "z", "last", "a", "first")
		_, err := s.Push("p:list", "one", "two")
		require.NoError(t, err)
		_, err = s.SetAdd("p:set", "b", "a")
		require.NoError(t, err)
		_, err = s.ZAdd("p:z", 3, "three")
		require.NoError(t, err)
		_, err = s.XAdd("p:stream", "1-0", []string{"field", "value"})
		require.NoError(t, err)
		require.NoError(t, s.Set("other", "unrelated"))
		// miniredis advertises a fixed NODES address and has no COMMAND GETKEYS.
		s.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
			if strings.EqualFold(cmd, "cluster") && len(args) == 1 && strings.EqualFold(args[0], "nodes") {
				p.WriteBulk("id " + s.Addr() + "@17000 myself,master - 0 0 1 connected 0-16383\n")
				return true
			}
			if strings.EqualFold(cmd, "command") && len(args) >= 3 && strings.EqualFold(args[0], "getkeys") {
				p.WriteLen(1)
				p.WriteBulk(args[2])
				return true
			}
			return false
		})
	}
	seed(left)
	seed(right)
	snapshot := func(s *miniredis.Miniredis, kind string) *clusterSnapshot {
		cfg, err := newSnapshotConfig([]string{s.Addr()}, kind, 0, "", "", false, "p:*", 0)
		require.NoError(t, err)
		result, err := snapshotRedis(cfg)
		require.NoError(t, err)
		return result
	}
	a, b := snapshot(left, "cluster"), snapshot(right, "standalone")
	require.Equal(t, map[string]string{"p:str": `string:"a\x00b"`, "p:hash": `hash:"a"="first"|"z"="last"`, "p:list": `list:"one"|"two"`, "p:set": `set:"a"|"b"`, "p:z": `zset:"three"="3"`, "p:stream": `stream:"1-0"["field"="value"]`}, a.keys)
	require.NoError(t, compareSnapshots(a, b))
	checkCLI := func(code int, want string) {
		var out, stderr bytes.Buffer
		args := []string{"-left-type", "cluster", "-left-addrs", left.Addr(), "-right-type", "standalone", "-right-addrs", right.Addr(), "-pattern", "p:*", "-verbose"}
		require.Equal(t, code, run(args, &out, &stderr))
		require.Contains(t, out.String()+stderr.String(), want)
		cmd := exec.Command(os.Args[0], "-test.run=^TestCompareSnapshotDifferences$", "--", "-left-type", "cluster", "-left-addrs", left.Addr(), "-right-type", "standalone", "-right-addrs", right.Addr(), "-pattern", "p:*", "-verbose")
		cmd.Env = append(os.Environ(), "GUNYU_COMPARE_CHILD=1")
		data, err := cmd.CombinedOutput()
		if code == 0 {
			require.NoError(t, err, "%s", data)
		} else {
			var exit *exec.ExitError
			require.ErrorAs(t, err, &exit)
			require.Equal(t, code, exit.ExitCode())
		}
		require.Contains(t, string(data), want)
	}
	checkCLI(0, "compare ok: pattern=p:* keys=6")
	_, err := right.Push("p:list", "two")
	require.NoError(t, err)
	checkCLI(1, `value mismatch on key p:list: left=list:"one"|"two" right=list:"one"|"two"|"two"`)
	right.Del("p:list")
	require.NoError(t, right.Set("p:extra", "x"))
	checkCLI(1, "left_only=[p:list] right_only=[p:extra]")
}

func TestCompareReportsSourceOfUnreadableSnapshot(t *testing.T) {
	left, right := miniredis.RunT(t), miniredis.RunT(t)
	require.NoError(t, left.DB(2).Set("p:k", "left"))
	require.NoError(t, right.DB(2).Set("p:k", "right"))
	args := []string{"-left-type", "standalone", "-right-type", "standalone", "-left-addrs", left.Addr(), "-right-addrs", right.Addr(), "-pattern", "p:*", "-left-db", "2", "-right-db", "2"}
	check := func(extra []string, code int, detail string) {
		t.Helper()
		var out, stderr bytes.Buffer
		require.Equal(t, code, run(append(append([]string(nil), args...), extra...), &out, &stderr))
		require.Contains(t, stderr.String(), detail)
		require.NotContains(t, out.String(), "compare ok")
	}
	check(nil, 1, `left=string:"left" right=string:"right"`)
	check([]string{"-left-addrs", left.Addr() + "," + right.Addr()}, 1, "duplicate key p:k had mismatched states")
	check([]string{"-left-type", "cluster"}, 2, "invalid left config")
	check([]string{"-right-type", "cluster"}, 2, "invalid right config")
	check([]string{"-left-addrs", ""}, 2, "required")
	check([]string{"-bad-flag"}, 2, "flag provided but not defined")
	right.RequireAuth("only-for-test")
	check(nil, 1, "snapshot right redis failed")
	left.RequireAuth("only-for-test")
	check(nil, 1, "snapshot left redis failed")
}

func TestSnapshotReadErrorNamesKeyAndDataType(t *testing.T) {
	for _, tc := range []struct{ kind, read string }{
		{"string", "GET"}, {"list", "LRANGE"}, {"hash", "HGETALL"}, {"set", "SMEMBERS"}, {"zset", "ZRANGE"}, {"stream", "XRANGE"},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			s := miniredis.RunT(t)
			require.NoError(t, s.Set("p:read", "fixture"))
			s.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
				if strings.EqualFold(cmd, "TYPE") {
					p.WriteBulk(tc.kind)
					return true
				}
				if strings.EqualFold(cmd, tc.read) {
					p.WriteError("ERR cannot read " + tc.kind)
					return true
				}
				return false
			})
			cfg, err := newSnapshotConfig([]string{s.Addr()}, "standalone", 0, "", "", false, "p:*", 0)
			require.NoError(t, err)
			snap, err := snapshotRedis(cfg)
			require.Nil(t, snap)
			require.ErrorContains(t, err, "p:read")
			require.ErrorContains(t, err, "cannot read "+tc.kind)
		})
	}
}

func TestDiscoverHealthySnapshotMastersAfterPromotion(t *testing.T) {
	seed := miniredis.RunT(t)
	stale := miniredis.RunT(t)
	stale.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
		if strings.EqualFold(cmd, "cluster") {
			p.WriteBulk("id 127.0.0.1:7000@17000 master,fail - 0 0 1 disconnected\n")
			return true
		}
		return false
	})
	seed.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
		if strings.EqualFold(cmd, "cluster") {
			p.WriteBulk("bad-line\nold 127.0.0.1:7000@17000 slave new 0 0 1 connected\nnew 127.0.0.1:7001@17001 myself,master - 0 0 2 connected 0-8191\nother 127.0.0.1:7002@17002 master - 0 0 1 connected 8192-16383\n")
			return true
		}
		return false
	})
	cfg, err := newSnapshotConfig([]string{stale.Addr(), seed.Addr()}, "cluster", 0, "", "", false, "app:*", 0)
	require.NoError(t, err)
	masters, err := discoverMasters(cfg)
	require.NoError(t, err)
	require.Equal(t, []string{"127.0.0.1:7001", "127.0.0.1:7002"}, masters)
}

func TestCompareRefusesIncompleteStreamState(t *testing.T) {
	for _, tc := range []struct {
		name    string
		row     interface{}
		message string
	}{
		{"entry_type", int64(1), "stream entry 0"},
		{"missing_fields", []interface{}{"3-0"}, "reply length"},
		{"invalid_id", []interface{}{[]interface{}{}, []interface{}{}}, " id"},
		{"invalid_fields", []interface{}{"3-0", int64(1)}, "fields"},
		{"unpaired_field", []interface{}{"3-0", []interface{}{"event"}}, "odd field/value"},
		{"invalid_field", []interface{}{"3-0", []interface{}{[]interface{}{}, "event"}}, "field 0"},
		{"invalid_value", []interface{}{"3-0", []interface{}{"field", []interface{}{}}}, "value 0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state, err := formatStreamState([]interface{}{tc.row})
			require.Empty(t, state)
			require.ErrorContains(t, err, tc.message)
		})
	}
}
