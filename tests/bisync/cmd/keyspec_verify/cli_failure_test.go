package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/stretchr/testify/require"
)

func TestVerificationExitWithMixedTargets(t *testing.T) {
	sample := filepath.Join(t.TempDir(), "fixture.json")
	require.NoError(t, os.WriteFile(sample, []byte(`[{"name":"counter","cmd":"incr","args":["balance"]}]`), 0600))
	target := func(key string) string {
		db := miniredis.RunT(t)
		db.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
			if strings.EqualFold(cmd, "command") {
				p.WriteLen(1)
				p.WriteBulk(key)
				return true
			}
			return false
		})
		return db.Addr()
	}
	accepted, rejected := target("balance"), target("other")
	for _, tc := range []struct {
		name, addrs string
		code        int
	}{
		{"accepted", accepted, 0}, {"first_failed", rejected + "," + accepted, 1}, {"last_failed", accepted + "," + rejected, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stderr bytes.Buffer
			require.Equal(t, tc.code, run([]string{"-addrs", tc.addrs, "-samples-file", sample, "-tags", "fixture.json"}, &stderr))
		})
	}
	var stderr bytes.Buffer
	require.Equal(t, 2, run([]string{"-samples-file", sample + ".missing", "-addrs", accepted}, &stderr))
	require.Contains(t, stderr.String(), "load samples error")
}
