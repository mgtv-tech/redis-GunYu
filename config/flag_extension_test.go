package config

import (
	"flag"
	"testing"

	"github.com/stretchr/testify/require"
)

type testReplayOptions struct {
	Mode        ReplayMode `long:"mode" default:"sync"`
	localPrefix string
	applied     bool
}

func (o *testReplayOptions) FlagParse(prefix string) { o.localPrefix = prefix }
func (o *testReplayOptions) FlagSet()                { o.applied = true }
func TestTypedFlagsApplyModeAfterParsing(t *testing.T) {
	old := flag.CommandLine
	defer func() { flag.CommandLine = old }()
	flag.CommandLine = flag.NewFlagSet("replay", flag.ContinueOnError)
	var options testReplayOptions
	FlagsParseToStruct("sink", &options)
	require.Equal(t, "sink", options.localPrefix)
	require.Equal(t, ReplayModeSync, options.Mode)
	require.NoError(t, flag.CommandLine.Parse([]string{"-sink.mode", "parallel"}))
	FlagsSetToStruct(&options)
	require.True(t, options.applied)
	require.Equal(t, ReplayModeParallel, options.Mode)
	require.True(t, options.Mode.UsesFrontier())
	require.False(t, ReplayModeSync.UsesFrontier())
	var optional struct{ Nested *testReplayOptions }
	FlagsSetToStruct(&optional)
	require.NotNil(t, optional.Nested)
	require.True(t, optional.Nested.applied)
}
func TestTopologyEqualityIncludesFullSlotAssignment(t *testing.T) {
	shards := func(lo, hi int) *RedisClusterShard {
		return &RedisClusterShard{Master: RedisNode{Address: "node"}, Slots: RedisSlots{Ranges: []RedisSlotRange{{Left: lo, Right: hi}}}}
	}
	a, b := shards(0, 8), shards(0, 9)
	require.False(t, a.CompareTypology(b))
	require.True(t, a.CompareTypology(a.Clone()))
	b.Slots.Ranges = append(b.Slots.Ranges, RedisSlotRange{Left: 10, Right: 20})
	require.False(t, a.Slots.Equal(&b.Slots))
	cfg := RedisConfig{Type: RedisTypeStandalone, Addresses: []string{"node"}}
	require.Nil(t, cfg.GetSlots("node"))
	cfg.SetClusterShards([]*RedisClusterShard{a})
	nodes := cfg.SelNodes(false, SelNodeStrategyMaster)
	require.Len(t, nodes, 1)
	require.Equal(t, "node", nodes[0].Address())
	var ch *ChannelConfig
	require.Zero(t, ch.BackendMaxSize())
	ch.SetBackendMaxSize(7)
}
