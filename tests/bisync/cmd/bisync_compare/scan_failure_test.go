package main

import (
	"strings"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/stretchr/testify/require"
)

func TestSnapshotErrorsDoNotReturnPartialComparison(t *testing.T) {
	for _, kind := range []string{"cluster", "standalone"} {
		for _, fault := range []string{"scan", "limit", "type"} {
			fault := fault
			if kind == "standalone" && fault == "limit" {
				continue
			}
			s := miniredis.RunT(t)
			addr := s.Addr()
			require.NoError(t, s.Set("one", "a"))
			require.NoError(t, s.Set("two", "b"))
			s.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
				if strings.EqualFold(cmd, fault) {
					p.WriteError("ERR read failed")
					return true
				}
				if strings.EqualFold(cmd, "cluster") && strings.EqualFold(args[0], "nodes") {
					p.WriteBulk("id " + addr + "@17000 myself,master - 0 0 1 connected 0-16383\n")
					return true
				}
				if strings.EqualFold(cmd, "command") && len(args) >= 3 {
					p.WriteLen(1)
					p.WriteBulk(args[2])
					return true
				}
				return false
			})
			limit := 0
			if fault == "limit" {
				limit = 1
			}
			cfg, err := newSnapshotConfig([]string{s.Addr()}, kind, 0, "", "", false, "*", limit)
			require.NoError(t, err)
			result, err := snapshotRedis(cfg)
			if fault == "limit" {
				require.NoError(t, err)
				if kind == "cluster" {
					require.Len(t, result.keys, 1)
					require.Contains(t, result.keys, "one")
				}
				continue
			}
			require.Error(t, err)
			require.Nil(t, result)
		}
	}
	_, err := newSnapshotConfig(nil, "standalone", 0, "", "", false, "*", 1)
	require.Error(t, err)
	_, err = newSnapshotConfig([]string{"localhost:1"}, "unknown", 0, "", "", false, "*", 1)
	require.Error(t, err)
}
