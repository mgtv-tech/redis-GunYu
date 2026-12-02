//go:build integration

package cluster

import (
	"context"
	"fmt"
	"net"
	"os"
	"testing"
	"time"

	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/util"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func isRedisAvailable(address string) bool {
	conn, err := net.DialTimeout("tcp", address, 2*time.Second)
	if err != nil {
		return false
	}
	conn.Close()
	return true
}

func testRedisAddr() string {
	if addr := os.Getenv("TEST_REDIS_ADDR"); addr != "" {
		return addr
	}
	return "127.0.0.1:6379"
}

func testRedisClusterAddr() string {
	if addr := os.Getenv("TEST_REDIS_CLUSTER_ADDR"); addr != "" {
		return addr
	}
	return "127.0.0.1:16300"
}

func requireRedisAvailable(t *testing.T, address string) {
	t.Helper()
	if isRedisAvailable(address) {
		return
	}
	if os.Getenv("REQUIRE_REDIS_INTEGRATION") == "1" {
		t.Fatalf("Redis not available at %s", address)
	}
	t.Skipf("Redis not available at %s, skipping integration test", address)
}

func TestRegistry(t *testing.T) {

	cfgs := []config.RedisConfig{
		{
			Addresses: []string{testRedisClusterAddr()},
			Type:      config.RedisTypeCluster,
		},
		{
			Addresses: []string{testRedisAddr()},
			Type:      config.RedisTypeStandalone,
		},
	}

	for _, temp := range cfgs {
		cfg := temp

		t.Run("", func(t *testing.T) {
			requireRedisAvailable(t, cfg.Addresses[0])

			ctx := context.Background()
			rc1, err := NewRedisCluster(ctx, cfg, 2)
			assert.Nil(t, err)

			rc2, err := NewRedisCluster(ctx, cfg, 2)
			assert.Nil(t, err)

			svcs := []string{"a1", "a2", "b1"}
			prefix := "/reg/"

			// registration
			assert.Nil(t, rc1.Register(context.Background(), prefix, svcs[0]))
			assert.Nil(t, rc2.Register(context.Background(), prefix, svcs[1]))
			assert.Nil(t, rc2.Register(context.Background(), prefix, svcs[2]))

			// discovery
			dis, err := rc2.Discover(context.Background(), prefix)
			assert.Nil(t, err)
			ids := util.SliceToMap[string](dis)

			for _, svc := range svcs {
				_, ok := ids[svc]
				assert.True(t, ok)
			}

			//  deregistration
			rc1.Close()
			rc2.Close()

			// discovery
			rc3, err := NewRedisCluster(ctx, cfg, 2)
			assert.Nil(t, err)

			dis, err = rc3.Discover(context.Background(), prefix)
			assert.Nil(t, err)
			ids = util.SliceToMap[string](dis)

			for _, svc := range svcs {
				_, ok := ids[svc]
				assert.False(t, ok)
			}
			rc3.Close()
		})

		t.Run("keepalive", func(t *testing.T) {
			requireRedisAvailable(t, cfg.Addresses[0])

			ctx := context.Background()
			rc1, err := NewRedisCluster(ctx, cfg, 2)
			assert.Nil(t, err)

			rc2, err := NewRedisCluster(ctx, cfg, 2)
			assert.Nil(t, err)

			svcs := []string{"a1", "a2", "b1"}
			prefix := "/reg/"

			// registration
			assert.Nil(t, rc1.Register(context.Background(), prefix, svcs[0]))
			assert.Nil(t, rc2.Register(context.Background(), prefix, svcs[1]))
			assert.Nil(t, rc2.Register(context.Background(), prefix, svcs[2]))

			time.Sleep(time.Second * 3)

			// discovery
			dis, err := rc2.Discover(context.Background(), prefix)
			assert.Nil(t, err)
			ids := util.SliceToMap[string](dis)

			for _, svc := range svcs {
				_, ok := ids[svc]
				assert.True(t, ok)
			}

			//  deregistration
			rc1.Close()
			rc2.Close()
		})
	}
}

func TestCampaign(t *testing.T) {
	cfgs := []config.RedisConfig{
		{
			Addresses: []string{testRedisClusterAddr()},
			Type:      config.RedisTypeCluster,
		},
		{
			Addresses: []string{testRedisAddr()},
			Type:      config.RedisTypeStandalone,
		},
	}

	for _, temp := range cfgs {
		cfg := temp

		t.Run("", func(t *testing.T) {
			requireRedisAvailable(t, cfg.Addresses[0])

			ctx := context.Background()
			rc1, err := NewRedisCluster(ctx, cfg, 2)
			if !assert.Nil(t, err) {
				return
			}
			defer rc1.Close()
			rc2, err := NewRedisCluster(ctx, cfg, 2)
			if !assert.Nil(t, err) {
				return
			}
			defer rc2.Close()

			electionKey := "/test/" + t.Name() + "/"
			elt1 := rc1.NewElection(ctx, electionKey, "1")
			elt2 := rc2.NewElection(ctx, electionKey, "2")

			// campagin -> leader
			role1, err := elt1.Campaign(context.Background())
			assert.Nil(t, err)
			assert.Equal(t, RoleLeader, role1)

			// campagin -> follower
			role2, err := elt2.Campaign(context.Background())
			assert.Nil(t, err)
			assert.Equal(t, RoleFollower, role2)

			// renew
			assert.Nil(t, elt1.Renew(context.Background()))
			assert.Equal(t, ErrNotLeader, elt2.Renew(context.Background()))

			// regign
			assert.Nil(t, elt1.Resign(context.Background()))

			// campaign -> leader
			role2, err = elt2.Campaign(context.Background())
			assert.Nil(t, err)
			assert.Equal(t, RoleLeader, role2)

			leader1, err := elt1.Leader(context.Background())
			assert.Nil(t, err)
			assert.Equal(t, "2", leader1.Address)

			// expired
			assert.Eventually(t, func() bool {
				role1, err = elt1.Campaign(context.Background())
				return err == nil && role1 == RoleLeader
			}, 5*time.Second, 100*time.Millisecond)
		})
	}
}

func TestStaleResignPreservesSuccessor(t *testing.T) {
	if os.Getenv("REQUIRE_REDIS_INTEGRATION") != "1" {
		t.Skip("requires the owned Redis integration runner")
	}
	for _, tc := range []struct {
		name      string
		addrEnv   string
		redisType config.RedisType
	}{
		{"standalone", "TEST_REDIS_ADDR", config.RedisTypeStandalone},
		{"cluster", "TEST_REDIS_CLUSTER_ADDR", config.RedisTypeCluster},
	} {
		t.Run(tc.name, func(t *testing.T) {
			addr := os.Getenv(tc.addrEnv)
			require.NotEmpty(t, addr, tc.addrEnv)
			requireRedisAvailable(t, addr)
			ctx := context.Background()
			cfg := config.RedisConfig{Addresses: []string{addr}, Type: tc.redisType}
			first, err := NewRedisCluster(ctx, cfg, 30)
			require.NoError(t, err)
			t.Cleanup(func() { assert.NoError(t, first.Close()) })
			second, err := NewRedisCluster(ctx, cfg, 30)
			require.NoError(t, err)
			t.Cleanup(func() { assert.NoError(t, second.Close()) })

			key := fmt.Sprintf("/test/%s/%d/%d", t.Name(), os.Getpid(), time.Now().UnixNano())
			a := first.NewElection(ctx, key, "A")
			b := second.NewElection(ctx, key, "B")
			t.Cleanup(func() {
				_, err := second.(*redisCluster).redisCli.Do("DEL", key)
				assert.NoError(t, err)
			})

			role, err := a.Campaign(ctx)
			require.NoError(t, err)
			require.Equal(t, RoleLeader, role)
			role, err = b.Campaign(ctx)
			require.NoError(t, err)
			require.Equal(t, RoleFollower, role)
			require.NoError(t, a.Resign(ctx))
			role, err = b.Campaign(ctx)
			require.NoError(t, err)
			require.Equal(t, RoleLeader, role)

			require.NoError(t, a.Resign(ctx))
			info, err := b.Leader(ctx)
			require.NoError(t, err, "B should remain the leader after A's stale resign")
			require.Equal(t, RoleLeader, info.Role)
			require.Equal(t, "B", info.Address)
			require.ErrorIs(t, a.Renew(ctx), ErrNotLeader)
			require.NoError(t, b.Renew(ctx))
		})
	}
}
