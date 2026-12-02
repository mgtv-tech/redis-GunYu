package config

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSelectedRoutesFollowShardPromotion(t *testing.T) {
	node := func(port int, role RedisRole) RedisNode {
		return RedisNode{Address: fmt.Sprintf("127.0.0.1:%d", port), Ip: "127.0.0.1", Port: port, Role: role, Health: healthOnline}
	}
	a, b, c := node(7100, RedisRoleMaster), node(7101, RedisRoleSlave), node(7102, RedisRoleMaster)
	first := &RedisClusterShard{Master: a, Slaves: []RedisNode{b}, Slots: RedisSlots{Ranges: []RedisSlotRange{{8192, 16383}}}}
	second := &RedisClusterShard{Master: c, Slots: RedisSlots{Ranges: []RedisSlotRange{{0, 8191}}}}
	cfg := RedisConfig{Type: RedisTypeCluster, Addresses: SliceString{b.Address, a.Address, c.Address}}
	require.NoError(t, cfg.fix())
	cfg.SetClusterShards([]*RedisClusterShard{first, second})
	before := cfg.Clone()
	cfg.SetMigrating(true)
	first = first.Clone()
	first.Master = node(7101, RedisRoleMaster)
	first.Slaves = []RedisNode{node(7100, RedisRoleSlave)}
	cfg.SetClusterShards([]*RedisClusterShard{first, second})
	require.True(t, cfg.IsCluster())
	require.True(t, cfg.IsMigrating())
	require.False(t, before.IsMigrating())
	require.False(t, first.CompareTypology(before.GetClusterShard(b.Address)))
	require.True(t, second.CompareTypology(before.GetClusterShard(c.Address)))
	require.Equal(t, []string{b.Address, a.Address}, first.AllAddresses())
	require.Equal(t, RedisRoleSlave, cfg.FindNode(a.Address).Role)
	require.Equal(t, RedisRoleMaster, cfg.FindNode(b.Address).Role)
	require.Nil(t, cfg.FindNode("old"))
	require.Nil(t, cfg.GetClusterShard("old"))
	require.Nil(t, cfg.SelNodeByAddress("old"))
	require.Equal(t, first.Slots, cfg.Index(0).slots)
	require.Equal(t, []RedisSlotRange{{0, 8191}, {8192, 16383}}, cfg.GetAllSlots().Ranges)
	for _, addr := range first.AllAddresses() {
		r := cfg.SelNodeByAddress(addr)
		require.NotNil(t, r)
		require.Equal(t, addr, r.Address())
		require.Equal(t, first.Slots, *r.GetSlots(addr))
		require.True(t, r.FindNode(addr).IsHealth())
		require.True(t, r.GetClusterOptions().HandleMoveErr)
	}
	require.Equal(t, []string{b.Address, c.Address}, GetAddressesFromRedisConfigSlice(cfg.SelNodes(false, SelNodeStrategyMaster)))
	require.Equal(t, []string{a.Address, c.Address}, GetAddressesFromRedisConfigSlice(before.SelNodes(false, SelNodeStrategyMaster)))
	require.Equal(t, []string{a.Address, c.Address}, GetAddressesFromRedisConfigSlice(cfg.SelNodes(true, SelNodeStrategyPreferSlave)))
	require.Equal(t, []string{a.Address}, GetAddressesFromRedisConfigSlice(cfg.SelNodes(true, SelNodeStrategySlave)))
}
