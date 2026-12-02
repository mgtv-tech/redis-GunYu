package main

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/stretchr/testify/require"
)

// Run the production flag loader and signal loop in a child so its exit status
// and signal registrations are isolated from the Go test process.
func TestCommandProcessExitReason(t *testing.T) {
	const child = "GUNYU_COMMAND_PROCESS_CHILD"
	if os.Getenv(child) == "1" {
		for i, arg := range os.Args {
			if arg == "--" {
				os.Args = append([]string{os.Args[0]}, os.Args[i+1:]...)
				flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
				main()
				return
			}
		}
		t.Fatal("missing separator")
	}
	start := func(ctx context.Context, args ...string) *exec.Cmd {
		c := exec.CommandContext(ctx, os.Args[0], append([]string{"-test.run=^TestCommandProcessExitReason$", "--"}, args...)...)
		c.Env = append(os.Environ(), child+"=1")
		return c
	}
	for _, tc := range []struct {
		name   string
		args   []string
		reason string
	}{
		{"unknown", []string{"-cmd", "unknown"}, "does not support command"},
		{"missing_yaml", []string{"-cmd", "sync", "-conf", filepath.Join(t.TempDir(), "missing.yaml")}, "no such file"},
		{"invalid_rdb", []string{"-cmd", "rdb", "-rdb.action", "load"}, "no rdb path"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			output, err := start(ctx, tc.args...).CombinedOutput()
			require.NoError(t, ctx.Err())
			var exit *exec.ExitError
			require.ErrorAs(t, err, &exit)
			require.Equal(t, 2, exit.ExitCode(), string(output))
			require.Contains(t, string(output), tc.reason)
		})
	}
	t.Run("graceful_sigterm", func(t *testing.T) {
		src, dst := miniredis.RunT(t), miniredis.RunT(t)
		l, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		addr := l.Addr().String()
		require.NoError(t, l.Close())
		dir := t.TempDir()
		path := filepath.Join(dir, "sync.yaml")
		require.NoError(t, os.WriteFile(path, []byte(fmt.Sprintf("server: {listen: %q, initialPaused: true}\ninput: {redis: {addresses: [%q], type: standalone, version: '7.4.1'}}\noutput: {redis: {addresses: [%q], type: standalone, version: '7.4.1'}}\nchannel: {storer: {dirPath: %q}}\nlog: {handler: {stdout: true}}\n", addr, src.Addr(), dst.Addr(), dir)), 0600))
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		c := start(ctx, "-cmd", "sync", "-conf", path)
		var log bytes.Buffer
		c.Stdout = &log
		c.Stderr = &log
		require.NoError(t, c.Start())
		done := make(chan struct{})
		var exit error
		go func() { defer close(done); exit = c.Wait() }()
		defer func() { cancel(); <-done }()
		httpc := &http.Client{Timeout: 300 * time.Millisecond}
		healthy := func() bool {
			resp, err := httpc.Get("http://" + addr + "/debug/health")
			if err != nil {
				return false
			}
			resp.Body.Close()
			return resp.StatusCode == 200
		}
		require.Eventually(t, healthy, 4*time.Second, 20*time.Millisecond)
		require.NoError(t, c.Process.Signal(syscall.SIGPIPE))
		require.True(t, healthy())
		require.NoError(t, c.Process.Signal(syscall.SIGTERM))
		select {
		case <-done:
		case <-ctx.Done():
			t.Fatal("sync process did not finish shutdown")
		}
		require.NoError(t, exit, log.String())
		require.Contains(t, log.String(), "received signal: terminated")
		require.False(t, healthy())
	})
}

func TestDispatchRejectsUnavailableConfigurationBeforeStartup(t *testing.T) {
	flags := config.GetFlag()
	old := *flags
	t.Cleanup(func() { *flags = old })
	path := filepath.Join(t.TempDir(), "missing.yaml")
	for _, mode := range []string{"sync", "rdb", "unknown"} {
		flags.Cmd, flags.ConfigPath = mode, path
		require.Panics(t, func() { _ = runCmd() }, mode)
	}
}
