package checkpoint

import (
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/stretchr/testify/require"
)

func migrationRedis(t *testing.T) (*miniredis.Miniredis, client.Redis) {
	t.Helper()
	s := miniredis.RunT(t)
	s.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
		if strings.EqualFold(cmd, "info") && len(args) == 1 && strings.EqualFold(args[0], "keyspace") {
			p.WriteBulk("# Keyspace\r\ndb0:keys=3,expires=0\r\ndb2:keys=1,expires=0\r\n")
			return true
		}
		return false
	})
	c, err := client.NewRedis(config.RedisConfig{Type: config.RedisTypeStandalone, Addresses: []string{s.Addr()}})
	require.NoError(t, err)
	t.Cleanup(func() { c.Close() })
	return s, c
}

type atMigrationPublish struct {
	client.Redis
	hook func() error
}

func (c atMigrationPublish) Do(cmd string, args ...interface{}) (interface{}, error) {
	if cmd == "eval" && strings.Contains(args[0].(string), "checkpoint mapping changed") {
		if err := c.hook(); err != nil {
			return nil, err
		}
	}
	return c.Redis.Do(cmd, args...)
}

func TestBisyncToOrdinaryPreservesHistoryAtAliasPublication(t *testing.T) {
	for _, outcome := range []string{"publish", "retry", "alias_rebound"} {
		t.Run(outcome, func(t *testing.T) {
			s, c := migrationRedis(t)
			from, to := BisyncCheckpointKeyPrefix+":producer", "ordinary"
			ids := []string{"new", "old"}
			require.NoError(t, SetCheckpointHash(c, "old", from))
			require.NoError(t, SetCheckpointHash(c, "unrelated", from))
			// A surviving slot latest is authoritative even if the root and mode
			// marker are missing. Its offset is valid only on the old history.
			record := BisyncCommitRecord{RunID: "old", Generation: 2, UnitSeq: 3, StartOffset: 100, EndOffset: 130}
			latest := BisyncLatestCheckpointKey(from, BisyncSlotTag(0))
			_, err := c.Do("HSET", append([]interface{}{latest}, record.HashArgs()...)...)
			require.NoError(t, err)
			require.NoError(t, s.Set("business", "7"))
			hook := atMigrationPublish{Redis: c, hook: func() error {
				switch outcome {
				case "retry":
					return errors.New("connection lost before mapping publication")
				case "alias_rebound":
					s.HSet(config.CheckpointKeyHashKey, "new", "elsewhere")
				}
				return nil
			}}
			err = UpdateCheckpoint(hook, to, ids)
			if outcome == "alias_rebound" {
				require.ErrorContains(t, err, "checkpoint mapping changed")
				require.Equal(t, "elsewhere", s.HGet(config.CheckpointKeyHashKey, "new"))
				require.Equal(t, from, s.HGet(config.CheckpointKeyHashKey, "old"))
			} else {
				if outcome == "retry" {
					require.ErrorContains(t, err, "connection lost")
					require.Equal(t, from, s.HGet(config.CheckpointKeyHashKey, "old"))
				} else {
					require.NoError(t, err)
				}
				require.NoError(t, UpdateCheckpoint(c, to, ids))
				require.Equal(t, to, s.HGet(config.CheckpointKeyHashKey, "new"))
				require.Empty(t, s.HGet(config.CheckpointKeyHashKey, "old"))
				cp, db, err := GetCheckpoint(c, to, ids)
				require.NoError(t, err)
				require.Equal(t, "old", cp.RunId)
				require.EqualValues(t, 130, cp.Offset)
				require.Zero(t, db)
			}
			require.Equal(t, from, s.HGet(config.CheckpointKeyHashKey, "unrelated"))
			require.True(t, s.Exists(latest))
			value, err := s.Get("business")
			require.NoError(t, err)
			require.Equal(t, "7", value)
		})
	}
}

func TestOrdinaryMigrationChecksBothBisyncFamilies(t *testing.T) {
	for _, tc := range []struct {
		name string
		mode BisyncMode
		want string
	}{
		{"latest_pending", BisyncModePipeline, "unconfirmed replay"},
		{"frontier_pending", BisyncModeSync, "unconfirmed replay"},
		{"mixed_unmarked", "", "both latest and frontier"},
		{"conflicting_destination", BisyncModeSync, "conflicts with bisync"},
		{"expired_history", BisyncModeSync, "expired source history"},
		{"commit_after_gap", BisyncModePipeline, "unmerged commits"},
		{"new_generation_root", BisyncModeSync, ""},
		{"journal_only", BisyncModePipeline, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, c := migrationRedis(t)
			ids := []string{"current", "old"}
			from := BisyncCheckpointKeyPrefix + ":source"
			const to = "ordinary"
			root := &CheckpointInfo{Key: from, RunId: "current", Offset: 100, BisyncGeneration: 2, BisyncRootRunID: "old"}
			if tc.name == "expired_history" {
				root.BisyncRootRunID = "expired"
			}
			if tc.name != "journal_only" {
				require.NoError(t, SetCheckpoint(c, root))
			}
			require.NoError(t, SetCheckpointHash(c, "current", from))
			if tc.mode != "" {
				require.NoError(t, SaveBisyncNamespaceMode(c, from, tc.mode))
			}
			tag := BisyncSlotTag(0)
			rec := BisyncCommitRecord{RunID: "old", UnitSeq: 1, Generation: 1, StartOffset: 800, EndOffset: 850}
			put := func(key string) {
				_, err := c.Do("HSET", append([]interface{}{key}, rec.HashArgs()...)...)
				require.NoError(t, err)
			}
			switch tc.name {
			case "latest_pending":
				s.HSet(BisyncLatestCheckpointKey(from, tag), ReplayPendingPrefix+"4", "unconfirmed")
			case "frontier_pending":
				s.HSet(BisyncGCFrontierKey(from, tag), ReplayPendingPrefix+"4", "unconfirmed")
			case "mixed_unmarked":
				rec.Generation = 2
				put(BisyncLatestCheckpointKey(from, tag))
				require.NoError(t, SaveBisyncFrontierSnapshot(c, BisyncFrontierKey(from), &BisyncFrontierSnapshot{Generation: 2, RunID: "old", UnitSeq: 2, Offset: 870}))
			case "conflicting_destination":
				s.DB(2).HSet(to, "current_runid", "current", "current_offset", "9000")
			case "new_generation_root":
				put(BisyncLatestCheckpointKey(from, tag))
			case "commit_after_gap", "journal_only":
				rec.Generation = 2
				if tc.name == "commit_after_gap" {
					rec.UnitSeq = 2
				}
				key := BisyncCommitRecordKey(from, tag, rec.UnitSeq)
				put(key)
				_, err := c.Do("ZADD", BisyncCommitIndexKey(from, tag), rec.UnitSeq, key)
				require.NoError(t, err)
			}
			err := UpdateCheckpoint(c, to, ids)
			if tc.want != "" {
				require.ErrorContains(t, err, tc.want)
				require.Equal(t, from, s.HGet(config.CheckpointKeyHashKey, "current"))
				return
			}
			require.NoError(t, err)
			cp, db, err := GetCheckpoint(c, to, ids)
			require.NoError(t, err)
			require.Equal(t, "old", cp.RunId)
			want := int64(100)
			if tc.name == "journal_only" {
				want = 850
			}
			require.Equal(t, want, cp.Offset)
			require.Zero(t, db)
		})
	}
}

func TestLegacyBisyncRootUsesSeparateOrdinaryName(t *testing.T) {
	s, c := migrationRedis(t)
	ids := []string{"current"}
	const from = "legacy"
	name, err := OrdinaryCheckpointName(c, from)
	require.NoError(t, err)
	require.Equal(t, from, name)
	require.NoError(t, SaveBisyncNamespaceMode(c, from, BisyncModeSync))
	require.NoError(t, SetCheckpointHash(c, ids[0], from))
	s.DB(2).HSet(from, "current_runid", "current", "current_offset", "110", "current_bisync_root_run_id", "current", "current_bisync_generation", "1")
	name, err = OrdinaryCheckpointName(c, from)
	require.NoError(t, err)
	require.NotEqual(t, from, name)
	require.NoError(t, UpdateCheckpoint(c, name, ids))
	cp, db, err := GetCheckpoint(c, name, ids)
	require.NoError(t, err)
	require.Equal(t, 2, db)
	require.EqualValues(t, 110, cp.Offset)
	require.Equal(t, "110", s.DB(2).HGet(from, "current_offset"))
}

func TestStandaloneBisyncGCChecksPendingAtDeletion(t *testing.T) {
	for _, which := range []string{"latest", "frontier"} {
		t.Run(which, func(t *testing.T) {
			s, c := migrationRedis(t)
			name := BisyncCheckpointKeyPrefix + ":gc"
			const run = "inactive"
			require.NoError(t, SetCheckpointHash(c, run, name))
			s.DB(2).HSet(name, "inactive_offset", "100", "inactive_runid", run, "inactive_mtime", "1")
			tag := BisyncSlotTag(0)
			key := BisyncLatestCheckpointKey(name, tag)
			if which == "frontier" {
				key = BisyncGCFrontierKey(name, tag)
			}
			var injected atomic.Bool
			s.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
				if strings.EqualFold(cmd, "eval") && injected.CompareAndSwap(false, true) {
					s.HSet(key, ReplayPendingPrefix+"2", "attempt")
				}
				if strings.EqualFold(cmd, "info") {
					p.WriteBulk("# Keyspace\r\ndb0:keys=1,expires=0\r\ndb2:keys=1,expires=0\r\n")
					return true
				}
				return false
			})
			total, removed, err := DelStaleCheckpoint(c, name, run, time.Hour, false)
			require.NoError(t, err)
			require.Equal(t, 1, total)
			require.Zero(t, removed)
			require.Equal(t, "100", s.DB(2).HGet(name, "inactive_offset"))
			s.DB(2).Del(name)
			// A namespace with no root can still own an unresolved write.
			removedAlias, err := DelEmptyCheckpointHash(c, run, name)
			require.NoError(t, err)
			require.False(t, removedAlias)
			require.Equal(t, name, s.HGet(config.CheckpointKeyHashKey, run))
			s.Del(key)
			removedAlias, err = DelEmptyCheckpointHash(c, run, name)
			require.NoError(t, err)
			require.True(t, removedAlias)
		})
	}
}
