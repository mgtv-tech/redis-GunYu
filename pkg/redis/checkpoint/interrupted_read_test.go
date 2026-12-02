package checkpoint

import (
	"errors"
	"fmt"
	"io"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	"github.com/stretchr/testify/require"
)

func TestJournalRecoveryRestartsFromSameContiguousRecord(t *testing.T) {
	s := miniredis.RunT(t)
	open := func() client.Redis {
		c, err := client.NewRedis(config.RedisConfig{Type: config.RedisTypeStandalone, Addresses: []string{s.Addr()}})
		require.NoError(t, err)
		return c
	}
	name := BisyncCheckpointKeyPrefix + ":orders"
	slot := BisyncSlotTag(0)
	ids := []string{"current"}
	c := open()
	defer c.Close()
	require.NoError(t, SaveBisyncFrontierSnapshot(c, BisyncFrontierKey(name), &BisyncFrontierSnapshot{RunID: ids[0], UnitSeq: 8, Generation: 3, Offset: 300}))
	rec := &BisyncCommitRecord{Key: BisyncCommitRecordKey(name, slot, 9), RunID: ids[0], UnitSeq: 9, Generation: 3, StartOffset: 300, EndOffset: 328}
	_, err := c.Do("hset", append([]interface{}{rec.Key}, rec.HashArgs()...)...)
	require.NoError(t, err)
	_, err = c.Do("zadd", BisyncCommitIndexKey(name, slot), 9, rec.Key)
	require.NoError(t, err)
	var index, fail atomic.Int32
	s.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
		if strings.EqualFold(cmd, "ping") {
			return false
		}
		if index.Add(1) == fail.Load() {
			p.WriteError("ERR read interrupted")
			return true
		}
		return false
	})
	verify := func() {
		r := open()
		defer r.Close()
		front, covered, err := LoadBisyncRecoveryFrontier(r, name, []uint16{0}, ids, nil)
		require.NoError(t, err)
		require.EqualValues(t, 328, front.Offset)
		require.EqualValues(t, 9, front.UnitSeq)
		require.Len(t, covered, 1)
		require.Equal(t, rec.Key, covered[0].Key)
	}
	verify()
	total := index.Load()
	for at := int32(1); at <= total; at++ {
		fail.Store(at)
		index.Store(0)
		r := open()
		frontier, _, err := LoadBisyncRecoveryFrontier(r, name, []uint16{0}, ids, nil)
		r.Close()
		require.ErrorContains(t, err, "read interrupted", "command %d", at)
		require.Nil(t, frontier)
		fail.Store(0)
		verify()
	}
}

func TestMalformedStoredCheckpointIsRejectedBeforeDeletion(t *testing.T) {
	s := miniredis.RunT(t)
	s.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
		if strings.EqualFold(cmd, "info") {
			p.WriteBulk("# Keyspace\r\ndb0:keys=2,expires=0\r\n")
			return true
		}
		return false
	})
	c, err := client.NewRedis(config.RedisConfig{Type: config.RedisTypeStandalone, Addresses: []string{s.Addr()}})
	require.NoError(t, err)
	defer c.Close()
	name := BisyncCheckpointKeyPrefix + ":live"
	for _, field := range []string{"r_offset", "r_mtime", "r_bisync_generation"} {
		require.NoError(t, SetCheckpoint(c, &CheckpointInfo{Key: name, RunId: "r", Offset: 404, BisyncGeneration: 4, Version: "test"}))
		s.HSet(name, field, "broken")
		_, _, err := GetCheckpoint(c, name, []string{"r"})
		require.Error(t, err, field)
		require.Equal(t, "broken", s.HGet(name, field))
	}
}

func TestRunIDChangeRecoversAcceptedOffsetAfterInterruption(t *testing.T) {
	run := func(t *testing.T, at int) int {
		s := miniredis.RunT(t)
		cfg := config.RedisConfig{Type: config.RedisTypeStandalone, Addresses: []string{s.Addr()}}
		c, err := client.NewRedis(cfg)
		require.NoError(t, err)
		defer c.Close()
		require.NoError(t, SetCheckpointHash(c, "previous", "orders"))
		require.NoError(t, SetCheckpoint(c, &CheckpointInfo{Key: "orders", RunId: "previous", Offset: 729, Version: "v1"}))
		var n atomic.Int32
		s.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
			if strings.EqualFold(cmd, "ping") {
				return false
			}
			if int(n.Add(1)) == at {
				p.WriteError("ERR rotate interrupted")
				return true
			}
			if strings.EqualFold(cmd, "info") {
				p.WriteBulk("# Keyspace\r\ndb0:keys=3,expires=0\r\n")
				return true
			}
			return false
		})
		ids := []string{"current", "previous"}
		err = UpdateCheckpoint(c, "rotated", ids)
		total := int(n.Load())
		if at != 0 {
			require.GreaterOrEqual(t, total, at)
		}
		if err != nil {
			require.Positive(t, at)
			other, e := client.NewRedis(cfg)
			require.NoError(t, e)
			defer other.Close()
			require.NoError(t, UpdateCheckpoint(other, "rotated", ids))
		}
		require.Equal(t, "rotated", s.HGet(config.CheckpointKeyHashKey, "current"))
		require.Equal(t, "729", s.HGet("rotated", "current_offset"))
		return total
	}
	total := run(t, 0)
	for at := 1; at <= total; at++ {
		t.Run(fmt.Sprint(at), func(t *testing.T) { run(t, at) })
	}
}

type contendedMapping struct {
	client.Redis
	inject func()
}

func (c *contendedMapping) Do(cmd string, args ...interface{}) (interface{}, error) {
	if strings.EqualFold(cmd, "hsetnx") {
		c.inject()
	}
	return c.Redis.Do(cmd, args...)
}
func TestConcurrentNamespaceCreationUsesWinningMapping(t *testing.T) {
	for _, winner := range []string{BisyncCheckpointKeyPrefix + ":winner", ""} {
		s := miniredis.RunT(t)
		c, err := client.NewRedis(config.RedisConfig{Type: config.RedisTypeStandalone, Addresses: []string{s.Addr()}})
		require.NoError(t, err)
		defer c.Close()
		contended := &contendedMapping{c, func() { s.HSet(config.CheckpointKeyHashKey, "run", winner) }}
		name, err := ResolveOrCreateBisyncCheckpointName(contended, []string{"run"})
		if winner == "" {
			require.ErrorContains(t, err, "checkpoint hash empty")
		} else {
			require.NoError(t, err)
		}
		require.Equal(t, winner, name)
		require.Equal(t, winner, s.HGet(config.CheckpointKeyHashKey, "run"))
		require.Len(t, s.Keys(), 1)
	}
}

type damagedReadClient struct {
	client.Redis
	command, stage string
}
type damagedReadBatch struct {
	common.CmdBatcher
	cli      *damagedReadClient
	affected bool
}

func (c damagedReadClient) NewBatcher(p bool) common.CmdBatcher {
	return &damagedReadBatch{CmdBatcher: c.Redis.NewBatcher(p), cli: &c}
}
func (b *damagedReadBatch) Put(cmd string, args ...interface{}) error {
	if strings.EqualFold(cmd, b.cli.command) {
		b.affected = true
		if b.cli.stage == "queue" {
			return errors.New("queue interrupted")
		}
	}
	return b.CmdBatcher.Put(cmd, args...)
}
func (b *damagedReadBatch) Exec() ([]interface{}, error) {
	if b.affected {
		switch b.cli.stage {
		case "exec":
			return nil, io.ErrUnexpectedEOF
		case "count":
			return nil, nil
		case "type":
			return []interface{}{int64(17)}, nil
		}
	}
	return b.CmdBatcher.Exec()
}
func TestRecoveryRejectsPartialBatchReplies(t *testing.T) {
	s := miniredis.RunT(t)
	c, err := client.NewRedis(config.RedisConfig{Type: config.RedisTypeStandalone, Addresses: []string{s.Addr()}})
	require.NoError(t, err)
	defer c.Close()
	name := BisyncCheckpointKeyPrefix + ":orders"
	ids := []string{"r"}
	slots := []uint16{0}
	base := &BisyncFrontierSnapshot{RunID: "r", UnitSeq: 4, Offset: 314, Generation: 1}
	key := BisyncFrontierKey(name)
	require.NoError(t, SaveBisyncFrontierSnapshot(c, key, base))
	for _, cmd := range []string{"hgetall", "zrangebyscore", "del"} {
		for _, stage := range []string{"queue", "exec", "count", "type"} {
			cli := damagedReadClient{c, cmd, stage}
			switch cmd {
			case "hgetall":
				rec, count, e := LoadBisyncRecoveryLatest(cli, name, slots, ids, nil)
				require.Error(t, e)
				require.Nil(t, rec)
				require.Zero(t, count)
			case "zrangebyscore":
				front, _, e := LoadBisyncRecoveryFrontier(cli, name, slots, ids, nil)
				require.Error(t, e)
				require.Nil(t, front)
			case "del":
				if stage == "count" || stage == "type" {
					continue
				}
				require.Error(t, DeleteBisyncCommitKeys(cli, []string{"", key}))
			}
			stored, e := LoadBisyncFrontierSnapshot(c, key, ids)
			require.NoError(t, e)
			require.EqualValues(t, 314, stored.Offset)
		}
	}
}
