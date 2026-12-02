package syncer

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/checkpoint"
)

func TestStaleCheckpointGCRetainsStartupRoot(t *testing.T) {
	for _, tc := range []struct {
		name       string
		checkpoint string
		modeField  bool
		bestDB     int
	}{
		{"dedicated bisync", checkpoint.BisyncCheckpointKeyPrefix + ":gc", false, 0},
		{"legacy bisync mode in plain root", config.CheckpointKey, true, 0},
		{"ordinary checkpoint orders by offset", config.CheckpointKey, false, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cli := &recoveryMultiDBRedis{fakeNamespaceRedis: newFakeNamespaceRedis(), extraDB: newFakeNamespaceRedis()}
			for db, offset := range []int64{100, 900} {
				cli.selected = uint32(db)
				root := &checkpoint.CheckpointInfo{Key: tc.checkpoint, RunId: "run", Offset: offset}
				if tc.modeField || tc.checkpoint != config.CheckpointKey {
					root.BisyncGeneration = int64(2 - db)
					root.BisyncRootRunID = "run"
				}
				require.NoError(t, checkpoint.SetCheckpoint(cli, root))
			}
			if tc.modeField {
				cli.selected = 0
				require.NoError(t, checkpoint.SaveBisyncNamespaceMode(cli, tc.checkpoint, checkpoint.BisyncModeSync))
			}
			before, db, err := checkpoint.GetCheckpoint(cli, tc.checkpoint, []string{"run"})
			require.NoError(t, err)
			require.Equal(t, tc.bestDB, db)
			total, deleted, err := checkpoint.DelStaleCheckpoint(cli, tc.checkpoint, "run", 0, true)
			require.NoError(t, err)
			require.Equal(t, 2, total)
			require.Equal(t, 1, deleted)
			after, db, err := checkpoint.GetCheckpoint(cli, tc.checkpoint, []string{"run"})
			require.NoError(t, err)
			require.Equal(t, tc.bestDB, db)
			require.Equal(t, before, after)
		})
	}
}

func TestLegacyInterruptedRenameRestoresMappedHistory(t *testing.T) {
	const name = checkpoint.BisyncCheckpointKeyPrefix + ":legacy-rename"
	ids := []string{"new", "old"}
	for _, tc := range []struct {
		name          string
		previous      *checkpoint.CheckpointInfo
		failAmbiguous bool
	}{
		{"same boundary", &checkpoint.CheckpointInfo{RunId: "old", Offset: 100}, false},
		{"missing predecessor", nil, true},
		{"different offset", &checkpoint.CheckpointInfo{RunId: "old", Offset: 110}, true},
		{"different generation", &checkpoint.CheckpointInfo{RunId: "old", Offset: 100, BisyncRootRunID: "old", BisyncGeneration: 1}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cli := newFakeNamespaceRedis()
			require.NoError(t, checkpoint.SetCheckpointHash(cli, "old", name))
			if tc.previous != nil {
				tc.previous.Key = name
				require.NoError(t, checkpoint.SetCheckpoint(cli, tc.previous))
			}
			// An interrupted old-binary rename left the new field group
			// without an origin while the index still pointed to the old ID.
			require.NoError(t, checkpoint.SetCheckpoint(cli, &checkpoint.CheckpointInfo{Key: name, RunId: "new", Offset: 100}))
			tag := checkpoint.BisyncSlotTag(0)
			record := &checkpoint.BisyncCommitRecord{RunID: "old", UnitSeq: 1, StartOffset: 100, EndOffset: 127, Key: checkpoint.BisyncCommitRecordKey(name, tag, 1)}
			seedFakeNamespaceHash(t, cli, record.Key, record.HashArgs())
			_, err := cli.Do("zadd", checkpoint.BisyncCommitIndexKey(name, tag), record.UnitSeq, record.Key)
			require.NoError(t, err)

			err = checkpoint.UpdateCheckpoint(cli, name, ids)
			if tc.failAmbiguous {
				require.ErrorIs(t, err, checkpoint.ErrBisyncJournalGap)
				require.Equal(t, name, cli.hashes[config.CheckpointKeyHashKey]["old"])
				require.NotContains(t, cli.hashes[config.CheckpointKeyHashKey], "new")
				require.NotContains(t, cli.hashes[name], "new_bisync_root_run_id")
				return
			}
			require.NoError(t, err)
			require.NoError(t, checkpoint.UpdateCheckpoint(cli, name, ids))
			root, _, err := checkpoint.GetCheckpoint(cli, name, ids)
			require.NoError(t, err)
			require.Equal(t, "old", root.BisyncRootRunID)
			frontier, _, err := checkpoint.LoadBisyncRecoveryFrontier(cli, name, []uint16{0}, ids, root)
			require.NoError(t, err)
			require.NotNil(t, frontier)
			require.Equal(t, int64(127), frontier.Offset)
			require.Equal(t, int64(1), frontier.UnitSeq)
		})
	}
}

func TestPlainCheckpointPartialOffsetDoesNotHideCompleteGroup(t *testing.T) {
	const name = config.CheckpointKey
	cli := &recoveryMultiDBRedis{fakeNamespaceRedis: newFakeNamespaceRedis(), extraDB: newFakeNamespaceRedis()}
	require.NoError(t, checkpoint.SetCheckpoint(cli, &checkpoint.CheckpointInfo{Key: name, RunId: "old", Offset: 500}))
	// A nontransactional HSET for runid/version can land before the HSET
	// for offset, including in the same database as a prior run's group.
	for _, db := range []uint32{0, 1} {
		cli.selected = db
		_, err := cli.Do("hset", name, "new_runid", "new", "new_version", "1")
		require.NoError(t, err)
	}
	root, db, err := checkpoint.GetCheckpoint(cli, name, []string{"new", "old"})
	require.NoError(t, err)
	require.Equal(t, 0, db)
	require.Equal(t, "old", root.RunId)
	require.Equal(t, int64(500), root.Offset)

	for _, bad := range []string{"", "invalid"} {
		cli.selected = 1
		_, err = cli.Do("hset", name, "new_offset", bad)
		require.NoError(t, err)
		_, _, err = checkpoint.GetCheckpoint(cli, name, []string{"new", "old"})
		require.ErrorContains(t, err, "parse offset")
	}
}

// Publish a new DB 0 root after GC has read the original roots in both DBs.
type checkpointReplaceDuringGC struct {
	*recoveryMultiDBRedis
	name string
	read int
}

func (cli *checkpointReplaceDuringGC) Do(cmd string, args ...interface{}) (interface{}, error) {
	reply, err := cli.recoveryMultiDBRedis.Do(cmd, args...)
	if err != nil || cmd != "hgetall" || args[0] != cli.name {
		return reply, err
	}
	cli.read++
	if cli.read == 2 {
		err = checkpoint.SetCheckpoint(cli.fakeNamespaceRedis, &checkpoint.CheckpointInfo{
			Key: cli.name, RunId: "run", Offset: 300, BisyncGeneration: 3, BisyncRootRunID: "run",
		})
	}
	return reply, err
}

func TestActiveBisyncStaleGCPreservesConcurrentDBZeroFullSync(t *testing.T) {
	const name = checkpoint.BisyncCheckpointKeyPrefix + ":concurrent-gc"
	cli := &checkpointReplaceDuringGC{
		recoveryMultiDBRedis: &recoveryMultiDBRedis{fakeNamespaceRedis: newFakeNamespaceRedis(), extraDB: newFakeNamespaceRedis()},
		name:                 name,
	}
	for db, generation := range []int64{1, 2} {
		cli.selected = uint32(db)
		require.NoError(t, checkpoint.SetCheckpoint(cli, &checkpoint.CheckpointInfo{
			Key: name, RunId: "run", Offset: 100, BisyncGeneration: generation, BisyncRootRunID: "run",
		}))
	}
	total, deleted, err := checkpoint.DelStaleCheckpoint(cli, name, "run", 0, true)
	require.NoError(t, err)
	require.Equal(t, 2, total)
	require.Equal(t, 0, deleted)
	root, db, err := checkpoint.GetCheckpoint(cli, name, []string{"run"})
	require.NoError(t, err)
	require.Equal(t, 0, db)
	require.Equal(t, int64(3), root.BisyncGeneration)
	require.Equal(t, int64(300), root.Offset)
	// Once the run ID is retired, the usual age limit applies to both DBs.
	total, deleted, err = checkpoint.DelStaleCheckpoint(cli, name, "run", 0, false)
	require.NoError(t, err)
	require.Equal(t, 2, total)
	require.Equal(t, 2, deleted)
}
