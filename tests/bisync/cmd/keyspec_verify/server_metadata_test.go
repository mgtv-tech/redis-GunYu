package main

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/stretchr/testify/require"
)

func TestVerificationRejectsUnresolvedOrMalformedServerKeys(t *testing.T) {
	s := miniredis.RunT(t)
	path := filepath.Join(t.TempDir(), "fixture.json")
	args := []string{"-addrs", "," + s.Addr() + ",", "-tags", ",test,,", "-samples-file", path}
	require.NoError(t, os.WriteFile(path, []byte("invalid"), 0600))
	require.Equal(t, 2, run(args, io.Discard))
	require.NoError(t, os.WriteFile(path, []byte(`[{"cmd":"test.unknown","name":"module key","args":["orders"],"tags":["test"]}]`), 0600))
	for _, reply := range []string{"keys", "badtype"} {
		reply := reply
		s.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
			if !strings.EqualFold(cmd, "command") {
				return false
			}
			if reply == "keys" {
				p.WriteLen(1)
				p.WriteBulk("orders")
			} else {
				p.WriteInt(12)
			}
			return true
		})
		require.Equal(t, 1, run(args, io.Discard))
	}
	require.Zero(t, run([]string{"-h"}, io.Discard))
	require.Equal(t, 2, run([]string{"-invalid"}, io.Discard))
	addr := s.Addr()
	s.Close()
	require.Equal(t, 2, verifyAddr(addr, nil, false))
}
