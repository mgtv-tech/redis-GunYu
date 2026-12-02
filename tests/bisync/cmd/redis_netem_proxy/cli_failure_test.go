package main

import (
	"context"
	"flag"
	"net"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestProxyStartupFailureExit(t *testing.T) {
	const child = "GUNYU_PROXY_FAILURE_CHILD"
	if os.Getenv(child) == "1" {
		for i, arg := range os.Args {
			if arg == "--" {
				os.Args = append([]string{os.Args[0]}, os.Args[i+1:]...)
				flag.CommandLine = flag.NewFlagSet("proxy", flag.ExitOnError)
				main()
				return
			}
		}
		t.Fatal("missing CLI arguments")
	}
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer occupied.Close()
	addr := occupied.Addr().String()
	for _, tc := range []struct {
		name   string
		args   []string
		exit   int
		reason string
	}{
		{"missing_upstream", []string{"-listen", addr}, 2, "are required"},
		{"negative_jitter", []string{"-listen", addr, "-upstream", addr, "-jitter", "-1s"}, 2, "--jitter must be >= 0"},
		{"negative_latency", []string{"-listen", addr, "-upstream", addr, "-latency", "-1s"}, 2, "--latency must be >= 0"},
		{"bad_map", []string{"-listen", addr, "-upstream", addr, "-rewrite-map", "missing-endpoint"}, 1, "invalid rewrite pair"},
		{"address_busy", []string{"-listen", addr, "-upstream", addr}, 1, "address already in use"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			c := exec.CommandContext(ctx, os.Args[0], append([]string{"-test.run=^TestProxyStartupFailureExit$", "--"}, tc.args...)...)
			c.Env = append(os.Environ(), child+"=1")
			output, err := c.CombinedOutput()
			require.NoError(t, ctx.Err())
			var exit *exec.ExitError
			require.ErrorAs(t, err, &exit)
			require.Equal(t, tc.exit, exit.ExitCode())
			require.Contains(t, string(output), tc.reason)
		})
	}
}
