//go:build integration

package syncer

import (
	"os"
	"testing"

	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/checkpoint"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	"github.com/stretchr/testify/require"
)

func watchedClusterTarget(t *testing.T) config.RedisConfig {
	t.Helper()
	addr := os.Getenv("TEST_REDIS_CLUSTER_ADDR")
	if addr == "" && os.Getenv("REQUIRE_REDIS_INTEGRATION") != "1" {
		t.Skip("requires integration Redis Cluster")
	}
	require.NotEmpty(t, addr)
	return config.RedisConfig{Type: config.RedisTypeCluster, Addresses: []string{addr}, ClusterOptions: &config.RedisClusterOptions{HandleMoveErr: true, HandleAskErr: true}}
}

func TestClusterReplayReservationLoss(t *testing.T) {
	checkReplayReservationLoss(t, watchedClusterTarget(t))
}

// Interpose on the first business command, after WATCH/HGET/MULTI were all
// acknowledged, using an independent socket to modify the real watched hash.
func TestClusterReplayWatchChangesBeforeExec(t *testing.T) {
	target := watchedClusterTarget(t)
	c, err := client.NewRedis(target)
	require.NoError(t, err)
	defer c.Close()
	owners, err := redis.GetSlotDistribution(c)
	require.NoError(t, err)
	const slot = 9000
	var owner string
	for _, o := range owners {
		if o.SlotLeftBoundary <= slot && o.SlotRightBoundary >= slot {
			owner = o.Master
			break
		}
	}
	require.NotEmpty(t, owner)
	for _, fault := range []string{"replace_attempt", "change_other_field"} {
		t.Run(fault, func(t *testing.T) {
			name, err := checkpoint.NewBisyncCheckpointName()
			require.NoError(t, err)
			base := name + ":{" + checkpoint.BisyncSlotTag(slot) + "}"
			key, count := base+":guard", base+":count"
			defer c.Do("DEL", key, count)
			_, err = c.Do("HSET", key, "pending", "attempt1")
			require.NoError(t, err)
			_, err = c.Do("SET", count, "0")
			require.NoError(t, err)
			data, err := client.NewRedis(config.RedisConfig{Addresses: []string{owner}})
			require.NoError(t, err)
			defer data.Close()
			watches := 0
			wire := common.TxnWire{Reader: data.BufioReader(), Flush: data.Flush, Receive: data.Receive, Discard: func() { _ = data.Close() }}
			wire.Send = func(cmd string, args ...interface{}) error {
				if cmd == "WATCH" {
					watches++
				}
				if cmd == "INCRBY" && watches == 1 {
					field := "other"
					if fault == "replace_attempt" {
						field = "pending"
					}
					_, err := c.Do("HSET", key, field, "attempt2")
					if err != nil {
						return err
					}
				}
				return data.Send(cmd, args...)
			}
			w := common.HashFieldWatch{Key: key, Field: "pending", Value: "attempt1"}
			_, err = w.Exec(wire, []string{"INCRBY"}, [][]interface{}{{count, 7}}, false)
			want := "7"
			if fault == "replace_attempt" {
				want = "0"
				require.ErrorIs(t, err, common.ErrTxnNotExecuted)
				require.ErrorContains(t, err, "reservation changed")
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, 2, watches, "Redis must first abort EXEC, then recheck the field")
			got, err := common.String(c.Do("GET", count))
			require.NoError(t, err)
			require.Equal(t, want, got)
			t.Logf("fault=%s watches=%d counter=%s", fault, watches, got)
		})
	}
}

func TestClusterWatchedBatchExecutesOnce(t *testing.T) {
	c, err := client.NewRedis(watchedClusterTarget(t))
	require.NoError(t, err)
	defer c.Close()
	checkWatchedBatchExecutesOnce(t, c)
}

func TestClusterReplayStopsAfterSameSlotRejection(t *testing.T) {
	checkReplayStopsAfterSameSlotRejection(t, watchedClusterTarget(t))
}
