package syncer

import (
	"context"
	"testing"

	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/checkpoint"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/stretchr/testify/require"
)

func TestBisyncRecoveryAfterTwoHistoryChanges(t *testing.T) {
	const name = "redis-gunyu-checkpoint-bisync:history"
	const offset = 1945
	tag := checkpoint.BisyncSlotTag(0)
	for _, mode := range []config.ReplayMode{config.ReplayModeSync, config.ReplayModePipeline} {
		t.Run(string(mode), func(t *testing.T) {
			cli := newFakeNamespaceRedis()
			ids := []string{"C", "B"}
			require.NoError(t, checkpoint.SetCheckpointHash(cli, "A", name))
			require.NoError(t, checkpoint.SetCheckpoint(cli, &checkpoint.CheckpointInfo{
				Key: name, RunId: "A", BisyncRootRunID: "A", BisyncGeneration: 2, Offset: offset,
			}))
			require.NoError(t, checkpoint.UpdateCheckpoint(cli, name, []string{"B", "A"}))
			writeProgress := func(id string, seq, start, end int64) {
				t.Helper()
				if mode == config.ReplayModeSync {
					record := checkpoint.BisyncCommitRecord{
						RunID: id, Generation: 2, UnitSeq: seq, StartOffset: start, EndOffset: end,
					}
					seedFakeNamespaceHash(t, cli, checkpoint.BisyncLatestCheckpointKey(name, tag), record.HashArgs())
				} else {
					require.NoError(t, checkpoint.SaveBisyncFrontierSnapshot(cli, checkpoint.BisyncFrontierKey(name),
						&checkpoint.BisyncFrontierSnapshot{RunID: id, Generation: 2, UnitSeq: seq, Offset: end}))
				}
			}
			// Older binaries wrote B here when migrating an A boundary to a
			// namespace indexed by B. A further alias change leaves B in replid2.
			writeProgress("B", 7, offset, offset)
			require.NoError(t, checkpoint.UpdateCheckpoint(cli, name, ids))
			ro := NewRedisOutput(RedisOutputConfig{
				CheckpointName: name, BisyncEnabled: true, ReplayMode: mode,
				Redis: config.RedisConfig{Type: config.RedisTypeStandalone},
			})
			ro.newRedisConn = func(context.Context) (client.Redis, error) { return cli, nil }
			assertStart := func(id string, off, seq int64) {
				t.Helper()
				sp, err := ro.StartPoint(context.Background(), ids)
				require.NoError(t, err)
				require.Equal(t, id, sp.RunId)
				require.False(t, sp.IsInitial())
				require.Equal(t, off, sp.Offset)
				require.Equal(t, seq, ro.bisyncSeq.Load())
				seed, err := newTestSyncerForCheckpointMigration().loadBisyncMigrationSeed(cli, name, ids, checkpoint.BisyncModeFromReplayMode(mode), []uint16{0})
				require.NoError(t, err)
				require.Equal(t, id, seed.RootRunID)
				require.Equal(t, off, seed.Offset)
				require.Equal(t, seq, seed.UnitSeq)
			}
			assertStart("A", offset, 0)

			// A nonempty latest record proves that B applied through this
			// offset. A global frontier at the same boundary by itself
			// cannot distinguish a B write from the old migration seed.
			writeProgress("B", 8, offset-20, offset)
			if mode == config.ReplayModeSync {
				assertStart("B", offset, 8)
			} else {
				assertStart("A", offset, 0)
			}

			// Actual application in an active history is valid even when that
			// history's numerical offset is below the old root.
			writeProgress("C", 8, 1500, 1600)
			assertStart("C", 1600, 8)
		})
	}
}

func TestBisyncSeedSelectsDBZero(t *testing.T) {
	const name = "redis-gunyu-checkpoint-bisync:db-zero"
	for _, mode := range []checkpoint.BisyncMode{checkpoint.BisyncModeSync, checkpoint.BisyncModeParallel} {
		t.Run(string(mode), func(t *testing.T) {
			// A successful multi-DB scan of a plain checkpoint can end in DB1.
			cli := &recoveryMultiDBRedis{fakeNamespaceRedis: newFakeNamespaceRedis(), extraDB: newFakeNamespaceRedis(), selected: 1}
			seed := &checkpoint.BisyncNamespaceSeed{RunID: "old", RootRunID: "old", Offset: 200}
			require.NoError(t, newTestSyncerForCheckpointMigration().seedBisyncNamespace(cli, name, "current", mode, seed))
			require.Empty(t, cli.extraDB.hashes)
			require.Equal(t, uint32(0), cli.selected)
			got, ok, err := checkpoint.LoadBisyncNamespaceMode(cli, name)
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, mode, got)
			root, db, err := checkpoint.GetCheckpoint(cli, name, []string{"current"})
			require.NoError(t, err)
			require.Equal(t, 0, db)
			require.Equal(t, int64(200), root.Offset)
			require.Equal(t, "old", root.BisyncRootRunID)
			require.Len(t, cli.hashes, 2) // root plus frontier/latest
		})
	}
}
