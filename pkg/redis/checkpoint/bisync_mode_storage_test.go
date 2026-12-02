package checkpoint

import (
	"strconv"
	"strings"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/stretchr/testify/require"
)

func TestModeRecoveryReadsPersistedRecords(t *testing.T) {
	for _, replay := range []config.ReplayMode{config.ReplayModeSync, config.ReplayModePipeline, config.ReplayModeParallel} {
		t.Run(string(replay), func(t *testing.T) {
			s := miniredis.RunT(t)
			connect := func() client.Redis {
				cli, err := client.NewRedis(config.RedisConfig{Type: config.RedisTypeStandalone, Addresses: []string{s.Addr()}})
				require.NoError(t, err)
				t.Cleanup(func() { cli.Close() })
				return cli
			}
			cli := connect()
			ids := []string{"current", "previous"}
			cp, err := ResolveOrCreateBisyncCheckpointName(cli, ids)
			require.NoError(t, err)
			require.Equal(t, cp, s.HGet(config.CheckpointKeyHashKey, ids[0]))
			root := &CheckpointInfo{Key: cp, Version: config.Version, RunId: ids[0], Offset: 1000, BisyncGeneration: 2, BisyncRootRunID: ids[0]}
			require.NoError(t, SetCheckpoint(cli, root))
			mode := BisyncModeFromReplayMode(replay)
			require.NoError(t, SaveBisyncNamespaceMode(cli, cp, mode))
			rec := &BisyncCommitRecord{Generation: 2, RunID: ids[0], UnitSeq: 1, StartOffset: 1000, EndOffset: 1070, Slot: 0, Digest: "abc", MTime: 21}
			tag := BisyncSlotTag(0)
			index := BisyncCommitIndexKey(cp, tag)
			if mode.UsesLatest() {
				rec.Key = BisyncLatestCheckpointKey(cp, tag)
			} else {
				require.True(t, mode.UsesFrontier())
				rec.Key = BisyncCommitRecordKey(cp, tag, 1)
			}
			batch := cli.NewTxnBatcher()
			require.NoError(t, batch.Put("INCRBY", "account", 3))
			require.NoError(t, batch.Put("HSET", append([]interface{}{rec.Key}, rec.HashArgs()...)...))
			if mode.UsesFrontier() {
				require.NoError(t, batch.Put("ZADD", index, 1, rec.Key))
			}
			_, err = batch.Exec()
			require.NoError(t, err)
			fresh := connect()
			saved, ok, err := LoadBisyncNamespaceMode(fresh, cp)
			require.NoError(t, err)
			require.True(t, ok)
			require.Equal(t, mode, saved)
			if saved.UsesLatest() {
				latest, count, err := LoadBisyncRecoveryLatest(fresh, cp, []uint16{0}, ids, root)
				require.NoError(t, err)
				require.Equal(t, 1, count)
				require.Equal(t, "latest", latest.RecordType)
				seed, err := NewBisyncNamespaceSeedFromRecord(latest)
				require.NoError(t, err)
				require.Equal(t, int64(1070), seed.Offset)
				require.Equal(t, int64(2), seed.Generation)
				require.False(t, s.Exists(index))
			} else {
				// A dangling index member has no hash and cannot advance the frontier.
				missing := BisyncCommitRecordKey(cp, tag, 2)
				_, err := fresh.Do("ZADD", index, 2, missing)
				require.NoError(t, err)
				frontier, records, err := LoadBisyncRecoveryFrontier(fresh, cp, []uint16{0}, ids, root)
				require.NoError(t, err)
				require.NotNil(t, frontier)
				require.EqualValues(t, 1070, frontier.Offset)
				require.EqualValues(t, 1, frontier.UnitSeq)
				require.Len(t, records, 1)
				require.Equal(t, rec.Key, records[0].Key)
				members, err := s.ZMembers(index)
				require.NoError(t, err)
				require.Equal(t, []string{rec.Key}, members)
				n, err := SaveBisyncGCFrontierAndDeleteCommits(fresh, cp, frontier, records)
				require.NoError(t, err)
				require.Equal(t, 1, n)
				require.False(t, s.Exists(rec.Key))
				require.False(t, s.Exists(index))
				next, remaining, err := LoadBisyncRecoveryFrontier(connect(), cp, []uint16{0}, ids, root)
				require.NoError(t, err)
				require.Empty(t, remaining)
				require.Equal(t, frontier, next)
			}
			v, err := s.Get("account")
			require.NoError(t, err)
			require.Equal(t, "3", v)
			require.Equal(t, "1000", s.HGet(cp, "current_offset"))
		})
	}
}

func TestRestartAfterInterruptedRootRename(t *testing.T) {
	for _, tc := range []struct {
		name     string
		next     int64
		conflict bool
	}{
		{"same_applied_boundary", 1000, false}, {"different_applied_boundary", 1100, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := miniredis.RunT(t)
			s.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
				if strings.EqualFold(cmd, "INFO") && len(args) == 1 && args[0] == "keyspace" {
					p.WriteBulk("# Keyspace\r\ndb0:keys=3,expires=0\r\n")
					return true
				}
				return false
			})
			c, err := client.NewRedis(config.RedisConfig{Type: config.RedisTypeStandalone, Addresses: []string{s.Addr()}})
			require.NoError(t, err)
			defer c.Close()
			cp := BisyncCheckpointKeyPrefix + ":migration"
			// An older binary copied the root under the successor ID but
			// stopped before switching the index to it.
			require.NoError(t, SetCheckpointHash(c, "previous", cp))
			setRoot := func(id string, off int64) {
				s.HSet(cp, id+"_runid", id, id+"_offset", strconv.FormatInt(off, 10), id+"_version", config.Version)
			}
			setRoot("previous", 1000)
			setRoot("current", tc.next)
			require.NoError(t, s.Set("account", "7"))
			err = UpdateCheckpoint(c, cp, []string{"current", "previous"})
			if tc.conflict {
				require.ErrorIs(t, err, ErrBisyncJournalGap)
				require.Equal(t, cp, s.HGet(config.CheckpointKeyHashKey, "previous"))
				require.Empty(t, s.HGet(config.CheckpointKeyHashKey, "current"))
			} else {
				require.NoError(t, err)
				require.NoError(t, UpdateCheckpoint(c, cp, []string{"current", "previous"}))
				name, run, err := GetCheckpointHash(c, []string{"current", "previous"})
				require.NoError(t, err)
				require.Equal(t, cp, name)
				require.Equal(t, "current", run)
				require.Empty(t, s.HGet(config.CheckpointKeyHashKey, "previous"))
				root, db, err := GetCheckpoint(c, name, []string{run})
				require.NoError(t, err)
				require.Zero(t, db)
				require.EqualValues(t, 1000, root.Offset)
				require.Equal(t, "previous", root.BisyncRootRunID)
			}
			v, err := s.Get("account")
			require.NoError(t, err)
			require.Equal(t, "7", v)
		})
	}
}

func TestCorruptModeMetadataPreventsRecovery(t *testing.T) {
	s := miniredis.RunT(t)
	c, err := client.NewRedis(config.RedisConfig{Type: config.RedisTypeStandalone, Addresses: []string{s.Addr()}})
	require.NoError(t, err)
	defer c.Close()
	name := BisyncCheckpointKeyPrefix + ":bad-record"
	ids := []string{"current"}
	const slot uint16 = 0
	tag := BisyncSlotTag(slot)
	latest := BisyncLatestCheckpointKey(name, tag)
	rec := BisyncCommitRecord{RunID: ids[0], UnitSeq: 1, StartOffset: 1000, EndOffset: 1070, Slot: slot}
	require.NoError(t, s.Set("account", "7"))
	for _, field := range []string{"unit_seq", "start_offset", "end_offset", "slot", "mtime", "bisync_generation"} {
		_, err := c.Do("HSET", append([]interface{}{latest}, rec.HashArgs()...)...)
		require.NoError(t, err)
		s.HSet(latest, field, "bad")
		got, _, err := LoadBisyncRecoveryLatest(c, name, []uint16{slot}, ids, nil)
		require.ErrorContains(t, err, latest)
		require.Nil(t, got)
	}
	frontier := BisyncFrontierKey(name)
	for _, field := range []string{"unit_seq", "end_offset", "mtime", "bisync_generation"} {
		require.NoError(t, SaveBisyncFrontierSnapshot(c, frontier, &BisyncFrontierSnapshot{RunID: ids[0], UnitSeq: 1, Offset: 1070}))
		s.HSet(frontier, field, "bad")
		got, records, err := LoadBisyncRecoveryFrontier(c, name, []uint16{slot}, ids, nil)
		require.Error(t, err)
		require.Nil(t, got)
		require.Empty(t, records)
	}
	require.Error(t, SaveBisyncNamespaceMode(c, name, "unrecognized"))
	s.HSet(name, "bisync_mode", "unrecognized")
	_, ok, err := LoadBisyncNamespaceMode(c, name)
	require.ErrorContains(t, err, name)
	require.False(t, ok)
	v, err := s.Get("account")
	require.NoError(t, err)
	require.Equal(t, "7", v)
}

func TestMirroredTransactionMetadataRetainsUnitIdentity(t *testing.T) {
	const slot uint16 = 17
	marker := BisyncMarker{RunID: "r1", SyncerID: "left", UnitSeq: 9, StartOffset: 1000, EndOffset: 1070, Slot: slot, Digest: "abc"}
	markerWire, err := EncodeBisyncMarker(marker)
	require.NoError(t, err)
	decoded, err := DecodeBisyncMarker(markerWire)
	require.NoError(t, err)
	marker.Version = config.Version
	require.Equal(t, marker, *decoded)
	record := BisyncCommitRecord{RunID: marker.RunID, SyncerID: marker.SyncerID, UnitSeq: marker.UnitSeq, StartOffset: marker.StartOffset, EndOffset: marker.EndOffset, Slot: slot, Digest: marker.Digest, Generation: 2}
	wire, err := EncodeBisyncCommitRecord(record)
	require.NoError(t, err)
	committed, err := DecodeBisyncCommitRecord(wire)
	require.NoError(t, err)
	require.Positive(t, committed.MTime)
	record.RecordType = "commit"
	record.Version = config.Version
	record.MTime = committed.MTime
	require.Equal(t, record, *committed)
	_, err = DecodeBisyncCommitRecord(wire[:len(wire)-1])
	require.Error(t, err)
	_, err = DecodeBisyncMarker(markerWire[:len(markerWire)-1])
	require.Error(t, err)
	cp, tag := "cp", BisyncSlotTag(slot)
	keyKinds := []struct {
		key     string
		matches func(string) bool
	}{
		{BisyncMarkerKey(cp, tag), IsBisyncMarkerKey}, {BisyncLatestCheckpointKey(cp, tag), IsBisyncLatestKey},
		{BisyncCommitRecordKey(cp, tag, 9), IsBisyncCommitKey}, {BisyncCommitIndexKey(cp, tag), IsBisyncCommitIndexKey},
		{BisyncGCFrontierKey(cp, tag), IsBisyncGCFrontierKey}, {BisyncRdbRecordKey(cp, tag, 9), IsBisyncRdbRecordKey},
	}
	for i, k := range keyKinds {
		for j, other := range keyKinds {
			require.Equal(t, i == j, k.matches(other.key), other.key)
		}
		require.False(t, k.matches("business:"+k.key))
	}
}
