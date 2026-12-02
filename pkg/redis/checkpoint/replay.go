package checkpoint

import (
	"fmt"
	"strconv"

	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
)

// The slot tag precedes the namespace, which can itself contain a hash tag.
func OrdinarySlotCheckpoint(name string, slot uint16) string {
	return config.CheckpointKey + ":txn:{" + BisyncSlotTag(slot) + "}:" + name
}

// Cluster transactions publish an acknowledgement beside the business keys
// before updating the root. A slot can migrate independently of the root.
func loadOrdinarySlotCheckpoints(c client.Redis, name string, ids []string, root *CheckpointInfo) (*CheckpointInfo, error) {
	entries, err := ordinarySlotCopies(c, name, ids)
	if err != nil {
		return nil, err
	}
	best := root
	for _, cp := range entries {
		if best == nil || cp.Offset > best.Offset {
			best = cp
		}
	}
	if best != nil && best != root {
		best.Key = name
	}
	return best, nil
}

func ordinarySlotCopies(c client.Redis, name string, ids []string) ([]*CheckpointInfo, error) {
	var entries []*CheckpointInfo
	for start := 0; start < redisClusterSlots; start += bisyncDeleteBatchSize {
		keys := make([]string, bisyncDeleteBatchSize)
		for i := range keys {
			keys[i] = OrdinarySlotCheckpoint(name, uint16(start+i))
		}
		maps, err := loadCheckpointHashes(c, keys)
		if err != nil {
			return nil, err
		}
		for i, fields := range maps {
			for _, id := range ids {
				if id == "" {
					continue
				}
				if pending := fields[ReplayPendingPrefix+id]; pending != "" {
					return nil, fmt.Errorf("unconfirmed replay in %s: %s", keys[i], pending)
				}
				raw, ok := fields[id+CheckpointOffsetSuffix]
				if !ok {
					continue
				}
				offset, err := strconv.ParseInt(raw, 10, 64)
				if err != nil {
					return nil, fmt.Errorf("invalid offset in %s: %w", keys[i], err)
				}
				mtime, err := strconv.ParseInt(fields[id+CheckpointMtimeSuffix], 10, 64)
				if err != nil {
					return nil, fmt.Errorf("invalid acknowledgement time in %s: %w", keys[i], err)
				}
				entries = append(entries, &CheckpointInfo{Key: keys[i], RunId: id, Offset: offset, Mtime: mtime, Version: fields[id+CheckpointVersionSuffix]})
			}
		}
	}
	return entries, nil
}

// Remove only the exact acknowledgement inspected by GC. A newly reserved or
// refreshed unit must keep its slot-local recovery evidence.
func deleteOrdinarySlotCopies(c client.Redis, name, id string, before int64) (int, int, error) {
	entries, err := ordinarySlotCopies(c, name, []string{id})
	if err != nil {
		return 0, 0, err
	}
	deleted := 0
	for _, cp := range entries {
		if before != 0 && cp.Mtime > before {
			continue
		}
		n, e := deleteOrdinarySlotCopy(c, cp)
		if e != nil {
			return len(entries), deleted, e
		}
		if n > 0 {
			deleted++
		}
	}
	return len(entries), deleted, nil
}

func deleteOrdinarySlotCopy(c client.Redis, cp *CheckpointInfo) (int, error) {
	const remove = `if redis.call('HEXISTS',KEYS[1],ARGV[1])==1 or redis.call('HGET',KEYS[1],ARGV[2])~=ARGV[3] or redis.call('HGET',KEYS[1],ARGV[4])~=ARGV[5] then return 0 end
return redis.call('HDEL',KEYS[1],ARGV[2],ARGV[4],ARGV[6],ARGV[7])`
	return common.Int(c.Do("eval", remove, 1, cp.Key, ReplayPendingPrefix+cp.RunId, cp.OffsetKey(), cp.Offset, cp.MTimeKey(), cp.Mtime, cp.RunIdKey(), cp.VersionKey()))
}
