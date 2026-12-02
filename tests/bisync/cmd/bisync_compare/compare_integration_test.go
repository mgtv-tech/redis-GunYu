//go:build integration && coverage_workload

package main

import (
	"bytes"
	"fmt"
	"testing"
	"time"

	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	"github.com/mgtv-tech/redis-GunYu/tests/internal/workloadtest"
	"github.com/stretchr/testify/require"
)

func TestCompareListDifferenceRealRedis(t *testing.T) {
	left := workloadtest.Seed(t, "NEXT_COVERAGE_CLUSTER_ADDR")
	right := workloadtest.Seed(t, "NEXT_COVERAGE_CLUSTER_RIGHT_ADDR")
	key := fmt.Sprintf("compare:list:%d", time.Now().UnixNano())
	push := func(addr string, want int) {
		t.Helper()
		cli, err := client.NewRedis(config.RedisConfig{Type: config.RedisTypeCluster, Addresses: config.SliceString{addr}})
		require.NoError(t, err)
		defer cli.Close()
		n, err := common.Int(cli.Do("RPUSH", key, "event"))
		require.NoError(t, err)
		require.Equal(t, want, n)
	}
	push(left, 1)
	push(right, 1)
	args := []string{"-left-addrs", left, "-right-addrs", right, "-pattern", key}
	var stdout, stderr bytes.Buffer
	require.Equal(t, 0, run(args, &stdout, &stderr), stderr.String())
	require.Contains(t, stdout.String(), "keys=1")
	push(right, 2)
	require.Equal(t, 1, run(args, &stdout, &stderr))
	require.Contains(t, stderr.String(), `left=list:"event" right=list:"event"|"event"`)
}
