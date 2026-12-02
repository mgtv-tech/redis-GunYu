package checkpoint

import (
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/stretchr/testify/require"
)

func TestLegacyRootSeedsKeepHistoryAcrossFormats(t *testing.T) {
	for _, rootID := range []string{"", "earlier"} {
		root := &CheckpointInfo{RunId: "active", Offset: 400, BisyncGeneration: 3, BisyncRootRunID: rootID}
		seed, err := NewBisyncNamespaceSeedFromCheckpoint(root, 123)
		require.NoError(t, err)
		want := rootID
		if want == "" {
			want = "active"
		}
		require.Equal(t, want, seed.RootRunID)
		require.Positive(t, seed.MTime)
		f := seed.FrontierSnapshot()
		r := seed.LatestRecord("scope")
		require.Equal(t, "active", f.RunID)
		require.Equal(t, f.RunID, r.RunID)
		require.EqualValues(t, 400, f.Offset)
		require.Equal(t, f.Offset, r.EndOffset)
		require.EqualValues(t, 0, f.UnitSeq)
		require.EqualValues(t, 3, f.Generation)
		require.EqualValues(t, 123, r.Slot)
		f.MTime = 0
		r.MTime = 0
		fs, err := NewBisyncNamespaceSeedFromFrontier(f, 123)
		require.NoError(t, err)
		rs, err := NewBisyncNamespaceSeedFromRecord(r)
		require.NoError(t, err)
		require.Positive(t, rs.MTime)
		require.Positive(t, fs.MTime)
		require.Equal(t, rs.Offset, fs.Offset)
		require.Equal(t, rs.Generation, fs.Generation)
		require.Equal(t, rs.RunID, fs.RunID)
	}
	_, err := NewBisyncNamespaceSeedFromRecord(nil)
	require.Error(t, err)
	_, err = NewBisyncNamespaceSeedFromCheckpoint(nil, 1)
	require.Error(t, err)
	_, err = NewBisyncNamespaceSeedFromFrontier(nil, 1)
	require.Error(t, err)
}

func TestRecoveryPrioritizesGenerationBeforeOffsets(t *testing.T) {
	old := &BisyncFrontierSnapshot{RunID: "old", Generation: 1, Offset: 8000, UnitSeq: 52}
	fresh := &BisyncFrontierSnapshot{RunID: "new", Generation: 2, Offset: 90, UnitSeq: 1}
	for _, pair := range [][2]*BisyncFrontierSnapshot{{old, fresh}, {fresh, old}, {fresh, nil}, {nil, fresh}} {
		got := NewerBisyncFrontier(pair[0], pair[1], "new", "old")
		require.Equal(t, fresh, got)
		got.Offset = -1
		require.EqualValues(t, 90, fresh.Offset)
	}
}

func TestNamespaceReadFailurePreservesBusinessAndIndex(t *testing.T) {
	s := miniredis.RunT(t)
	c, err := client.NewRedis(config.RedisConfig{Addresses: []string{s.Addr()}, Type: config.RedisTypeStandalone})
	require.NoError(t, err)
	defer c.Close()
	ids := []string{"r1"}
	name, err := ResolveOrCreateBisyncCheckpointName(c, ids)
	require.NoError(t, err)
	again, err := ResolveOrCreateBisyncCheckpointName(c, ids)
	require.NoError(t, err)
	require.Equal(t, name, again)
	_, err = ResolveOrCreateBisyncCheckpointName(c, nil)
	require.Error(t, err)
	require.NoError(t, s.Set("account", "7"))
	s.SetError("ERR target unavailable")
	_, err = ResolveOrCreateBisyncCheckpointName(c, ids)
	require.ErrorContains(t, err, "target unavailable")
	require.ErrorContains(t, DelCheckpointHash(c, ids[0]), "target unavailable")
	require.ErrorContains(t, SetCheckpointHash(c, ids[0], "other"), "target unavailable")
	_, err = GetAllCheckpointHash(c)
	require.ErrorContains(t, err, "target unavailable")
	_, _, err = LoadBisyncNamespaceMode(c, name)
	require.ErrorContains(t, err, "target unavailable")
	_, err = LoadBisyncFrontierSnapshot(c, BisyncFrontierKey(name), ids)
	require.ErrorContains(t, err, "target unavailable")
	s.SetError("")
	require.Equal(t, name, s.HGet(config.CheckpointKeyHashKey, "r1"))
	v, err := s.Get("account")
	require.NoError(t, err)
	require.Equal(t, "7", v)
}
