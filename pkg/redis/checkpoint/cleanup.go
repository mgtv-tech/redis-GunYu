package checkpoint

import (
	"errors"
	"fmt"

	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/proto"
)

// DelCheckpointHistory clears a paused input's current and previous IDs from
// one namespace. The returned flag records a successful or unacknowledged
// mutation. Until the final HDEL commits, a new reader can still recover the
// exact same DB, run ID and offset. After it commits, the reset is complete.
func DelCheckpointHistory(cli client.Redis, name string, ids []string) (bool, error) {
	if len(ids) == 0 {
		return false, nil
	}
	dbs, err := getDbMap(cli)
	if err != nil {
		return false, err
	}
	_, root, bisync, err := scanCheckpoints(cli, name, ids)
	if err != nil {
		return false, err
	}
	var slots []*CheckpointInfo
	if cli.RedisType() == config.RedisTypeCluster && !bisync {
		slots, err = ordinarySlotCopies(cli, name, ids)
		if err != nil {
			return false, err
		}
	}
	// Match loadOrdinarySlotCheckpoints, including its preference for the
	// root on a tie and for the first slot with a strictly greater offset.
	var finalSlot *CheckpointInfo
	best := root.cpi
	for _, cp := range slots {
		if cp.Offset > best.Offset {
			best, finalSlot = cp, cp
		}
	}
	changed := false
	removeSlot := func(cp *CheckpointInfo) error {
		n, err := deleteOrdinarySlotCopy(cli, cp)
		if err == nil && n == 0 {
			return fmt.Errorf("slot checkpoint changed while deleting %s run ID %s", cp.Key, cp.RunId)
		}
		changed = changed || n > 0 || unknownDeletion(err)
		return err
	}
	fields := []interface{}{name}
	for _, id := range ids {
		cp := CheckpointInfo{RunId: id}
		for _, field := range cp.removalFields() {
			fields = append(fields, field)
		}
		fields = append(fields, "replay_confirmed:"+id)
	}
	removeRoot := func(db int) error {
		if err := redis.SelectDB(cli, uint32(db)); err != nil {
			return err
		}
		n, err := common.Int64(cli.Do("hdel", fields...))
		changed = changed || n > 0 || unknownDeletion(err)
		if err != nil {
			return fmt.Errorf("HDEL DB%d checkpoint %s run IDs %v: %w", db, name, ids, err)
		}
		return nil
	}
	for _, cp := range slots {
		if cp != finalSlot {
			if err := removeSlot(cp); err != nil {
				return changed, err
			}
		}
	}
	for db := range dbs {
		if finalSlot == nil && int(db) == root.db {
			continue
		}
		if err := removeRoot(int(db)); err != nil {
			return changed, err
		}
	}
	switch {
	case finalSlot != nil:
		err = removeSlot(finalSlot)
	case root.db >= 0:
		err = removeRoot(root.db)
	}
	return changed, err
}

// Both deletion commands perform one HDEL. A Redis error establishes that
// HDEL failed. A broken connection or malformed reply leaves the outcome open.
func unknownDeletion(err error) bool {
	var clusterErr common.RedisError
	var standaloneErr proto.RedisError
	return err != nil && !errors.As(err, &clusterErr) && !errors.As(err, &standaloneErr)
}
