//go:build integration && coverage_workload

// Package workloadtest checks reports and Redis values for the two workload CLIs.
package workloadtest

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	"github.com/stretchr/testify/require"
)

func Seed(t *testing.T, env string) string {
	t.Helper()
	addr := os.Getenv(env)
	host, _, err := net.SplitHostPort(addr)
	require.NoError(t, err, env)
	require.True(t, net.ParseIP(host).IsLoopback(), addr)
	return addr
}

// Child enters the production CLI only when this test binary is re-executed with CLI arguments.
func Child(main func()) {
	if os.Getenv("GUNYU_WORKLOAD_TEST_CHILD") != "1" {
		return
	}
	for i, arg := range os.Args[1:] {
		if arg == "--" {
			os.Args = append([]string{os.Args[0]}, os.Args[i+2:]...)
			flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
			main()
			os.Exit(0)
		}
	}
}

func RunCLI[T any](t *testing.T, args ...string) T {
	t.Helper()
	dir := os.Getenv("NEXT_COVERAGE_RESULTS")
	if dir == "" {
		dir = t.TempDir()
	}
	path := filepath.Join(dir, t.Name()+".json")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	args = append([]string{"-test.run", "^" + t.Name() + "$", "--"}, args...)
	cmd := exec.CommandContext(ctx, os.Args[0], append(args, "-report-json", path)...)
	cmd.Env = append(os.Environ(), "GUNYU_WORKLOAD_TEST_CHILD=1")
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	output, err := cmd.Output()
	require.NoError(t, err, "report=%s stderr=%s stdout=%s", path, stderr.String(), output)
	var stdout, report T
	require.NoError(t, json.Unmarshal(output, &stdout), "stdout=%s", output)
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(data, &report))
	require.Equal(t, stdout, report)
	t.Logf("CLI report %s: %s", path, data)
	return report
}

type Reader struct {
	T   *testing.T
	CLI client.Redis
}

func (r Reader) String(cmd, key string, args ...interface{}) string {
	r.T.Helper()
	v, err := common.String(r.CLI.Do(cmd, append([]interface{}{key}, args...)...))
	require.NoError(r.T, err, "%s %s", cmd, key)
	return v
}

func (r Reader) Strings(cmd, key string, args ...interface{}) []string {
	r.T.Helper()
	v, err := common.Strings(r.CLI.Do(cmd, append([]interface{}{key}, args...)...))
	require.NoError(r.T, err, "%s %s", cmd, key)
	return v
}

func (r Reader) Hash(key string) map[string]string {
	r.T.Helper()
	v, err := common.StringMap(r.CLI.Do("HGETALL", key))
	require.NoError(r.T, err, key)
	return v
}

func (r Reader) Int(cmd, key string) int {
	r.T.Helper()
	v, err := common.Int(r.CLI.Do(cmd, key))
	require.NoError(r.T, err, "%s %s", cmd, key)
	return v
}
