package checkpoint

import (
	"errors"
	"io"
	"strconv"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	"github.com/stretchr/testify/require"
)

// Exercise the deterministic Cluster key scan on a single in-process keyspace.
// Filtering outside HGETALL would hide discovery bugs, so every slot is queried.
type slotAckTarget struct {
	client.Redis
	beforeDelete func(string) error
}

func (c slotAckTarget) RedisType() config.RedisType { return config.RedisTypeCluster }

func (c slotAckTarget) Do(cmd string, args ...interface{}) (interface{}, error) {
	if cmd == "eval" && c.beforeDelete != nil {
		if err := c.beforeDelete(args[2].(string)); err != nil {
			return nil, err
		}
	}
	return c.Redis.Do(cmd, args...)
}

func putSlotAck(s *miniredis.Miniredis, key, run string, offset, mtime int64) {
	cp := CheckpointInfo{RunId: run, Offset: offset, Mtime: mtime, Version: "ack-v1"}
	s.HSet(key, cp.KeyValus()...)
}

func TestSlotAckDiscoveryRequiresCompleteEvidence(t *testing.T) {
	const root = "ordinary:{source}"
	s, c := migrationRedis(t)
	target := slotAckTarget{Redis: c}
	first, last := OrdinarySlotCheckpoint(root, 0), OrdinarySlotCheckpoint(root, 16383)
	putSlotAck(s, root, "current", 1000, 1)
	putSlotAck(s, first, "current", 1010, 2)
	putSlotAck(s, last, "old", 1100, 3)
	s.HSet(last, ReplayPendingPrefix+"other", "leave unrelated writer alone")

	ids := []string{"current", "old", ""}
	cp, db, err := GetCheckpoint(target, root, ids)
	require.NoError(t, err)
	require.Equal(t, CheckpointInfo{Key: root, RunId: "old", Offset: 1100, Mtime: 3, Version: "ack-v1"}, *cp)
	require.Zero(t, db)
	for _, tc := range []struct{ field, value, want string }{
		{ReplayPendingPrefix + "old", "attempt awaiting result", "unconfirmed replay"},
		{"old_offset", "corrupt", "invalid offset"},
		{"old_mtime", "corrupt", "invalid acknowledgement time"},
	} {
		t.Run(tc.field, func(t *testing.T) {
			prev := s.HGet(last, tc.field)
			s.HSet(last, tc.field, tc.value)
			defer func() {
				if prev == "" {
					s.HDel(last, tc.field)
				} else {
					s.HSet(last, tc.field, prev)
				}
			}()
			cp, _, err := GetCheckpoint(target, root, ids)
			require.ErrorContains(t, err, tc.want)
			require.Nil(t, cp)
			changed, err := DelCheckpointHistory(target, root, ids)
			require.ErrorContains(t, err, tc.want)
			require.False(t, changed)
			require.Equal(t, "1000", s.HGet(root, "current_offset"))
			require.Equal(t, "1010", s.HGet(first, "current_offset"))
		})
	}
	// An earlier valid root cannot be accepted if even one read batch fails.
	broken := damagedReadClient{Redis: target, command: "hgetall", stage: "exec"}
	cp, _, err = GetCheckpoint(broken, root, ids)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.Nil(t, cp)
}

func TestSlotAckCleanupPreservesAuthorityUntilLastMutation(t *testing.T) {
	const root, run = "orders-checkpoint", "orders-run"
	for _, scenario := range []string{"higher_slot_ack", "root_tie", "concurrent_refresh", "transport_loss"} {
		t.Run(scenario, func(t *testing.T) {
			s, c := migrationRedis(t)
			first, last := OrdinarySlotCheckpoint(root, 0), OrdinarySlotCheckpoint(root, 16383)
			putSlotAck(s, first, run, 100, 1)
			putSlotAck(s, last, run, 1100, 3)
			rootOffset := int64(1000)
			if scenario == "root_tie" {
				rootOffset = 1100
			}
			putSlotAck(s, root, run, rootOffset, 2)
			putSlotAck(s, last, "other", 1200, 4)
			require.NoError(t, s.Set("business", "12"))
			target := slotAckTarget{Redis: c}
			target.beforeDelete = func(key string) error {
				if key != last {
					return nil
				}
				switch scenario {
				case "concurrent_refresh":
					s.HSet(last, run+"_mtime", "4")
					return nil
				case "transport_loss":
					return errors.New("connection lost")
				default:
					return common.RedisError("NOPERM checkpoint delete")
				}
			}
			changed, err := DelCheckpointHistory(target, root, []string{run})
			require.Error(t, err)
			require.True(t, changed, "the stale first-slot copy was deleted")
			require.Empty(t, s.HGet(first, run+"_offset"))
			if scenario == "root_tie" {
				require.Equal(t, "1100", s.HGet(root, run+"_offset"))
			} else {
				require.Empty(t, s.HGet(root, run+"_offset"))
			}
			require.Equal(t, "1100", s.HGet(last, run+"_offset"))
			fresh := slotAckTarget{Redis: c}
			cp, _, err := GetCheckpoint(fresh, root, []string{run})
			require.NoError(t, err)
			require.Equal(t, run, cp.RunId)
			require.EqualValues(t, 1100, cp.Offset)
			changed, err = DelCheckpointHistory(fresh, root, []string{run})
			require.NoError(t, err)
			require.True(t, changed)
			require.Empty(t, s.HGet(last, run+"_offset"))
			require.Empty(t, s.HGet(root, run+"_offset"))
			require.Equal(t, "1200", s.HGet(last, "other_offset"))
			v, err := s.Get("business")
			require.NoError(t, err)
			require.Equal(t, "12", v)
		})
	}
}

func TestSlotAckGCReportsOnlyDeletedCopies(t *testing.T) {
	const root, run = "cleanup", "obsolete"
	s, c := migrationRedis(t)
	target := slotAckTarget{Redis: c}
	keys := []string{OrdinarySlotCheckpoint(root, 1), OrdinarySlotCheckpoint(root, 2), OrdinarySlotCheckpoint(root, 3)}
	newTime := time.Now().UnixNano()
	for i, key := range keys {
		putSlotAck(s, key, run, int64(i+1), 1)
	}
	s.HSet(keys[1], run+"_mtime", strconv.FormatInt(newTime, 10))
	target.beforeDelete = func(key string) error {
		if key == keys[2] {
			return common.RedisError("NOPERM retention")
		}
		return nil
	}
	total, removed, err := DelStaleCheckpoint(target, root, run, time.Hour, false)
	require.ErrorContains(t, err, "NOPERM retention")
	require.Equal(t, 3, total)
	require.Equal(t, 1, removed)
	require.Empty(t, s.HGet(keys[0], run+"_offset"))
	require.Equal(t, "2", s.HGet(keys[1], run+"_offset"))
	require.Equal(t, "3", s.HGet(keys[2], run+"_offset"))
	target.beforeDelete = nil
	total, removed, err = DelStaleCheckpoint(target, root, run, time.Hour, false)
	require.NoError(t, err)
	require.Equal(t, 2, total)
	require.Equal(t, 1, removed)
	require.Equal(t, "2", s.HGet(keys[1], run+"_offset"))
}
