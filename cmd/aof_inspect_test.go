package cmd

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/stretchr/testify/require"
)

func TestInspectAOFReadsFromSelectedOffset(t *testing.T) {
	// Prefix with an invalid command frame. Starting at the next frame must
	// reach EOF without reporting the prefix's argument error.
	const bad = "+not-an-array\r\n"
	const valid = "*2\r\n$4\r\nINCR\r\n$1\r\nn\r\n"
	path := filepath.Join(t.TempDir(), "100.aof")
	data := append(make([]byte, 16), []byte(bad+valid)...)
	require.NoError(t, os.WriteFile(path, data, 0600))
	for _, tc := range []struct {
		offset, size int64
		diagnostic   string
	}{{99, -1, "expect Array"}, {100 + int64(len(bad)), 9999, "EOF"}} {
		args := config.AofCmdFlags{Action: "cmd", Path: path, Offset: tc.offset, Size: tc.size}
		captureAOFCommand(t, args)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestAOFParseAndVerifyOutput$", "--", "-cmd", "aof", "-aof.action", "cmd", "-aof.path", path, "-aof.offset", strconv.FormatInt(tc.offset, 10), "-aof.size", strconv.FormatInt(tc.size, 10))
		child.Env = append(os.Environ(), aofTestChild+"=1")
		log, err := child.CombinedOutput()
		cancel()
		require.NoError(t, err, string(log))
		require.Contains(t, string(log), tc.diagnostic)
		if tc.offset > 100 {
			require.False(t, bytes.Contains(log, []byte("expect Array")))
		}
	}
	unchanged, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, data, unchanged)
}
