package cluster

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/stretchr/testify/require"
)

func TestRedisLeaseHandoverPreservesNewOwner(t *testing.T) {
	db := miniredis.RunT(t)
	ctx := context.Background()
	member := func(id string) (Cluster, Election) {
		c, err := NewRedisCluster(ctx, config.RedisConfig{Type: config.RedisTypeStandalone, Addresses: []string{db.Addr()}}, 4)
		require.NoError(t, err)
		require.NoError(t, c.Register(ctx, "test/registry/", id))
		return c, c.NewElection(ctx, "test/input/", id)
	}
	a, first := member("peer-a")
	b, next := member("peer-b")
	defer b.Close()
	defer a.Close()
	discovered, err := b.Discover(ctx, "test/registry/")
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"peer-a", "peer-b"}, discovered)
	campaign := func(e Election, want ClusterRole) {
		t.Helper()
		got, err := e.Campaign(ctx)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	owner := func(want string) {
		t.Helper()
		info, err := first.Leader(ctx)
		require.NoError(t, err)
		require.Equal(t, RoleInfo{Role: RoleLeader, Address: want}, *info)
	}
	campaign(first, RoleLeader)
	campaign(next, RoleFollower)
	require.ErrorIs(t, next.Renew(ctx), ErrNotLeader)
	require.NoError(t, next.Resign(ctx))
	owner("peer-a")
	db.FastForward(3 * time.Second)
	require.NoError(t, first.Renew(ctx))
	db.FastForward(2 * time.Second)
	owner("peer-a")
	require.NoError(t, first.Resign(ctx))
	campaign(next, RoleLeader)
	require.NoError(t, first.Resign(ctx))
	owner("peer-b")
	db.FastForward(5 * time.Second)
	campaign(first, RoleLeader)
	owner("peer-a")
}
