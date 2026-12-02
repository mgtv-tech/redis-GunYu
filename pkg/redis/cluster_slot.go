package redis

import (
	"fmt"
	"sort"

	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/errors"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
)

// @TODO it's deprecated
func GetSlotDistribution(cli client.Redis) ([]SlotOwner, error) {
	owners, err := getSlotOwners(cli)
	if err != nil {
		return nil, err
	}
	sort.Slice(owners, func(i, j int) bool {
		return owners[i].SlotLeftBoundary < owners[j].SlotLeftBoundary
	})
	return owners, nil
}

func getSlotOwners(cli client.Redis) ([]SlotOwner, error) {
	content, err := cli.Do("cluster", "slots")
	if err != nil {
		return nil, err
	}
	shards, ok := content.([]interface{})
	if !ok {
		return nil, errors.Errorf("invalid result : %v", content)
	}

	ret := make([]SlotOwner, 0, 3)
	// fetch each shard info
	for index, shard := range shards {
		shardVar, ok := shard.([]interface{})
		if !ok || len(shardVar) < 3 {
			return nil, errors.Errorf("CLUSTER SLOTS range %d requires two bounds and a primary: %v", index, shard)
		}
		left, err := common.Int(shardVar[0], nil)
		if err != nil {
			return nil, errors.Errorf("CLUSTER SLOTS range %d left bound: %w", index, err)
		}
		// Returning the successful left conversion's error here used to accept a nil right bound.
		right, err := common.Int(shardVar[1], nil)
		if err != nil {
			return nil, errors.Errorf("CLUSTER SLOTS range %d right bound: %w", index, err)
		}
		if left < 0 || right < left || right >= 16384 {
			return nil, errors.Errorf("CLUSTER SLOTS range %d has invalid bounds [%d, %d]", index, left, right)
		}

		// iterator each role
		var master string
		slave := make([]string, 0, 2)
		for i := 2; i < len(shardVar); i++ {
			roleVar, ok := shardVar[i].([]interface{})
			if !ok || len(roleVar) < 2 {
				return nil, errors.Errorf("invalid result : %v", shardVar[i])
			}
			ip, err := common.String(roleVar[0], nil)
			if err != nil {
				return nil, errors.WithStack(err)
			}
			port, err := common.Int(roleVar[1], nil)
			if err != nil {
				return nil, errors.WithStack(err)
			}
			combine := fmt.Sprintf("%s:%d", ip, port)
			if i == 2 {
				master = combine
			} else {
				slave = append(slave, combine)
			}
		}

		ret = append(ret, SlotOwner{
			Master:            master,
			Slave:             slave,
			SlotLeftBoundary:  left,
			SlotRightBoundary: right,
		})
	}

	return ret, nil
}

func GetClusterSlotDistribution(cli client.Redis) (map[string]*config.RedisSlots, *config.RedisSlots, error) {
	owners, err := getSlotOwners(cli)
	if err != nil {
		return nil, nil, err
	}

	redisSlots := &config.RedisSlots{}
	slotMap := make(map[string]*config.RedisSlots)
	for _, owner := range owners {
		slots := config.RedisSlotRange{Left: owner.SlotLeftBoundary, Right: owner.SlotRightBoundary}
		redisSlots.Ranges = append(redisSlots.Ranges, slots)
		for _, addr := range append(owner.Slave, owner.Master) {
			if slotMap[addr] == nil {
				slotMap[addr] = &config.RedisSlots{}
			}
			slotMap[addr].Ranges = append(slotMap[addr].Ranges, slots)
		}
	}

	for _, slot := range slotMap {
		sort.Sort(slot)
	}

	return slotMap, redisSlots, nil
}

func CheckSlotDistributionEqual(src, dst []SlotOwner) bool {
	if len(src) != len(dst) {
		return false
	}

	for i := 0; i < len(src); i++ {
		if src[i].SlotLeftBoundary != dst[i].SlotLeftBoundary ||
			src[i].SlotRightBoundary != dst[i].SlotRightBoundary {
			return false
		}
	}
	return true
}
