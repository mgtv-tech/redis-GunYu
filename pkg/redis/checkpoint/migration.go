package checkpoint

import (
	"fmt"

	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
)

// OrdinaryCheckpointName preserves legacy bisync roots that occupy the ordinary
// key. Keep the alternate root in the original cluster slot.
func OrdinaryCheckpointName(c client.Redis, configured string) (string, error) {
	if err := redis.SelectDB(c, 0); err != nil {
		return "", err
	}
	_, legacy, err := LoadBisyncNamespaceMode(c, configured)
	if err != nil {
		return "", err
	}
	if legacy {
		return config.CheckpointKey + ":ordinary:{" + BisyncSlotTag(redis.KeyToSlot(configured)) + "}:" + configured, nil
	}
	return configured, nil
}

// The root may be an RDB boundary, including one on a previous source
// history. Use the same comparison and journal reconstruction as restart.
func ordinaryMigrationPoint(c client.Redis, name string, ids []string, root *CheckpointInfo, rootDB int) (*CheckpointInfo, int, error) {
	mode, marked, err := LoadBisyncNamespaceMode(c, name)
	if err != nil {
		return nil, 0, err
	}
	latest, _, err := LoadBisyncRecoveryLatest(c, name, nil, ids, root)
	if err != nil {
		return nil, 0, err
	}
	frontier, _, later, err := LoadBisyncReplayFrontier(c, name, nil, ids, root)
	if err != nil {
		return nil, 0, err
	}
	if len(later) > 0 {
		return nil, 0, fmt.Errorf("%w: cannot detach %s with %d unmerged commits", ErrBisyncJournalGap, name, len(later))
	}
	if marked && (mode.UsesLatest() && frontier != nil && frontier.UnitSeq > 0 || mode.UsesFrontier() && latest != nil) {
		return nil, 0, fmt.Errorf("%w: recovery records contradict mode %s in namespace %s", ErrBisyncJournalGap, mode, name)
	}
	if !marked {
		// A frontier reconstructed from the root alone has sequence zero.
		// It is shared evidence, including in a sync namespace.
		if latest != nil && frontier != nil && frontier.UnitSeq > 0 {
			return nil, 0, fmt.Errorf("%w: both latest and frontier identify recovery for unmarked namespace %s", ErrBisyncJournalGap, name)
		}
		mode = BisyncModeSync
		if latest == nil {
			mode = BisyncModeParallel
		}
	}
	point := &CheckpointInfo{RunId: "?", Offset: -1, Version: config.Version}
	db := 0
	if mode.UsesFrontier() {
		if frontier != nil {
			point.RunId, point.Offset = frontier.RunID, frontier.Offset
			if frontier.UnitSeq == 0 && rootDB >= 0 {
				db = rootDB
			}
		}
	} else {
		useRoot, err := BisyncLatestUsesRoot(root, latest, ids, true)
		if err != nil {
			return nil, 0, err
		}
		if useRoot {
			point.RunId, point.Offset, db = root.RunId, root.Offset, rootDB
			if root.BisyncRootRunID != "" {
				point.RunId = root.BisyncRootRunID
			}
		} else if latest != nil {
			point.RunId, point.Offset = latest.RunID, latest.EndOffset
		}
	}
	return point, db, nil
}

func migrateBisyncToOrdinary(c client.Redis, from, to, mappedID string, ids []string, root *CheckpointInfo, rootDB int) error {
	point, db, err := ordinaryMigrationPoint(c, from, ids, root, rootDB)
	if err != nil {
		return err
	}
	if point.Offset >= 0 && !MatchBisyncRunID(point.RunId, ids) {
		return fmt.Errorf("bisync checkpoint %s at offset %d belongs to expired source history %s", from, point.Offset, point.RunId)
	}
	// A previous ordinary run may have left a root in another DB, or a
	// slot-local acknowledgement. Never publish an alias to a conflicting
	// history or to an offset ahead of the accepted bisync boundary.
	target, targetDB, isBisync, err := getCheckpointWithMeta(c, to, ids)
	if err != nil {
		return err
	}
	if isBisync || target.Offset >= 0 && (target.RunId != point.RunId || target.Offset > point.Offset || target.Offset == point.Offset && targetDB != db) {
		return fmt.Errorf("destination checkpoint %s at %s/%d DB%d conflicts with bisync checkpoint %s at %s/%d DB%d", to, target.RunId, target.Offset, targetDB, from, point.RunId, point.Offset, db)
	}
	if point.Offset >= 0 {
		if err := redis.SelectDB(c, uint32(db)); err != nil {
			return err
		}
		point.Key = to
		if err := SetCheckpoint(c, point); err != nil {
			return err
		}
	}
	if err := redis.SelectDB(c, 0); err != nil {
		return err
	}
	// Publish and retire the index entries together. The old namespace
	// (including journals) remains usable by other aliases on this target.
	const publish = `local old = redis.call('HGET', KEYS[1], ARGV[1])
local current = redis.call('HGET', KEYS[1], ARGV[2])
if old ~= ARGV[3] or (ARGV[1] ~= ARGV[2] and current) then
    return redis.error_reply('checkpoint mapping changed during bisync migration')
end
redis.call('HSET', KEYS[1], ARGV[2], ARGV[4])
if ARGV[1] ~= ARGV[2] then redis.call('HDEL', KEYS[1], ARGV[1]) end
return 1`
	args := []interface{}{publish, 1, config.CheckpointKeyHashKey}
	if c.RedisType() != config.RedisTypeCluster {
		tag := BisyncSlotTag(0)
		args = []interface{}{checkStandaloneBisyncPending + publish, 3, config.CheckpointKeyHashKey, BisyncLatestCheckpointKey(from, tag), BisyncGCFrontierKey(from, tag)}
	}
	args = append(args, mappedID, ids[0], from, to)
	n, err := common.Int(c.Do("eval", args...))
	if err == nil && n != 1 {
		return fmt.Errorf("unconfirmed replay during migration of %s", from)
	}
	return err
}
