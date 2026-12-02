//go:build integration

package syncer

import (
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/checkpoint"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
)

type redisBeforeGC struct {
	client.Redis
	beforeTxn func()
}

func (r *redisBeforeGC) NewTxnBatcher() common.CmdBatcher {
	if r.beforeTxn != nil {
		r.beforeTxn()
		r.beforeTxn = nil
	}
	return r.Redis.NewTxnBatcher()
}

func TestBisyncGCFenceWriteFailureWithRealRedis(t *testing.T) {
	for _, tc := range []struct {
		topology config.RedisType
		envName  string
	}{
		{config.RedisTypeStandalone, "TEST_REDIS_ADDR"},
		{config.RedisTypeCluster, "TEST_REDIS_CLUSTER_ADDR"},
	} {
		t.Run(tc.topology.String(), func(t *testing.T) {
			addr := os.Getenv(tc.envName)
			if addr == "" && os.Getenv("REQUIRE_REDIS_INTEGRATION") != "1" {
				t.Skipf("set %s to run the integration test", tc.envName)
			}
			require.NotEmpty(t, addr)
			cli, err := client.NewRedis(config.RedisConfig{
				Addresses: []string{addr}, Type: tc.topology,
				ClusterOptions: &config.RedisClusterOptions{HandleAskErr: true, HandleMoveErr: true},
			})
			require.NoError(t, err)
			t.Cleanup(func() { _ = cli.Close() })

			ns, err := checkpoint.NewBisyncCheckpointName()
			require.NoError(t, err)
			var records []*checkpoint.BisyncCommitRecord
			var fences, indexes []string
			for i, slot := range []uint16{0, 9000} {
				tag := checkpoint.BisyncSlotTag(slot)
				seq := int64(i + 1)
				key := checkpoint.BisyncCommitRecordKey(ns, tag, seq)
				index := checkpoint.BisyncCommitIndexKey(ns, tag)
				fence := checkpoint.BisyncGCFrontierKey(ns, tag)
				t.Cleanup(func() {
					for _, k := range []string{key, index, fence} {
						_, err := cli.Do("del", k)
						require.NoError(t, err)
					}
				})
				_, err := cli.Do("hset", key, "unit_seq", seq)
				require.NoError(t, err)
				_, err = cli.Do("zadd", index, seq, key)
				require.NoError(t, err)
				records = append(records, &checkpoint.BisyncCommitRecord{Key: key, Slot: slot, UnitSeq: seq})
				fences = append(fences, fence)
				indexes = append(indexes, index)
			}
			_, err = cli.Do("set", fences[0], "wrong-type")
			require.NoError(t, err)
			frontier := &checkpoint.BisyncFrontierSnapshot{RunID: "test", UnitSeq: 2, Offset: 210}
			// The cluster client may deliver Redis errors in the reply value.
			// Neither a global snapshot nor the RDB boundary may acknowledge a failed HSET.
			require.ErrorContains(t, checkpoint.SaveBisyncFrontierSnapshot(cli, fences[0], frontier), "WRONGTYPE")
			require.ErrorContains(t, checkpoint.SetCheckpoint(cli, &checkpoint.CheckpointInfo{
				Key: fences[0], RunId: "test", Offset: 210, BisyncGeneration: 1, BisyncRootRunID: "test",
			}), "WRONGTYPE")
			deleted, err := checkpoint.SaveBisyncGCFrontierAndDeleteCommits(cli, ns, frontier, records)
			require.ErrorContains(t, err, "WRONGTYPE")
			require.Equal(t, 1, deleted)

			assertInt := func(want int, cmd string, args ...interface{}) {
				t.Helper()
				got, err := common.Int(cli.Do(cmd, args...))
				require.NoError(t, err)
				require.Equal(t, want, got)
			}
			assertInt(1, "exists", records[0].Key)
			assertInt(1, "zcard", indexes[0])
			assertInt(0, "exists", records[1].Key)
			assertInt(0, "zcard", indexes[1])
			seq, err := common.String(cli.Do("hget", fences[1], "unit_seq"))
			require.NoError(t, err)
			require.Equal(t, "2", seq)
			pong, err := common.String(cli.Do("ping"))
			require.NoError(t, err)
			require.Equal(t, "PONG", pong)

			_, err = cli.Do("del", fences[0])
			require.NoError(t, err)
			deleted, err = checkpoint.SaveBisyncGCFrontierAndDeleteCommits(cli, ns, frontier, records[:1])
			require.NoError(t, err)
			require.Equal(t, 1, deleted)
			assertInt(0, "exists", records[0].Key)
			assertInt(0, "zcard", indexes[0])
			seq, err = common.String(cli.Do("hget", fences[0], "unit_seq"))
			require.NoError(t, err)
			require.Equal(t, "2", seq)

			// Simulate two members left by an older DEL-success/ZREM-failure.
			// Restore one journal between the recovery read and conditional prune.
			_, err = cli.Do("zadd", indexes[0], 1, records[0].Key)
			require.NoError(t, err)
			recreated := checkpoint.BisyncCommitRecordKey(ns, checkpoint.BisyncSlotTag(0), 3)
			t.Cleanup(func() { _, _ = cli.Do("del", recreated) })
			_, err = cli.Do("zadd", indexes[0], 3, recreated)
			require.NoError(t, err)
			recovering := &redisBeforeGC{Redis: cli, beforeTxn: func() {
				record := checkpoint.BisyncCommitRecord{RunID: "test", UnitSeq: 3, StartOffset: 210, EndOffset: 230}
				_, err := cli.Do("hset", append([]interface{}{recreated}, record.HashArgs()...)...)
				require.NoError(t, err)
			}}
			recovered, _, err := checkpoint.LoadBisyncRecoveryFrontier(recovering, ns, []uint16{0, 9000}, []string{"test"}, nil)
			require.NoError(t, err)
			require.Equal(t, int64(210), recovered.Offset)
			require.Nil(t, recovering.beforeTxn)
			members, err := common.Strings(cli.Do("zrange", indexes[0], 0, -1))
			require.NoError(t, err)
			require.Equal(t, []string{recreated}, members)
			recovered, _, err = checkpoint.LoadBisyncRecoveryFrontier(cli, ns, []uint16{0, 9000}, []string{"test"}, nil)
			require.NoError(t, err)
			require.Equal(t, int64(230), recovered.Offset)
		})
	}
}

func TestBisyncGCRecoversIndexAfterACLRepair(t *testing.T) {
	addr := os.Getenv("TEST_REDIS_ADDR")
	if addr == "" && os.Getenv("REQUIRE_REDIS_INTEGRATION") != "1" {
		t.Skip("set TEST_REDIS_ADDR to run the integration test")
	}
	require.NotEmpty(t, addr)
	cfg := config.RedisConfig{Type: config.RedisTypeStandalone, Addresses: []string{addr}}
	admin, err := client.NewRedis(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = admin.Close() })

	ns, err := checkpoint.NewBisyncCheckpointName()
	require.NoError(t, err)
	tag := checkpoint.BisyncSlotTag(0)
	key := checkpoint.BisyncCommitRecordKey(ns, tag, 1)
	index := checkpoint.BisyncCommitIndexKey(ns, tag)
	fence := checkpoint.BisyncGCFrontierKey(ns, tag)
	user := "gc-test-" + ns
	cfg.UserName, cfg.Password = user, ns
	_, err = admin.Do("acl", "setuser", user, "on", ">"+cfg.Password,
		"~"+ns+"*", "~"+checkpoint.BisyncKeyPrefix+":"+ns+":*",
		"+ping", "+multi", "+exec", "+eval", "+hset", "+del", "+exists", "+hgetall", "+zrangebyscore")
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := admin.Do("acl", "deluser", user)
		require.NoError(t, err)
		_, err = admin.Do("del", key, index, fence)
		require.NoError(t, err)
	})
	cli, err := client.NewRedis(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = cli.Close() })

	rec := &checkpoint.BisyncCommitRecord{Key: key, UnitSeq: 1, RunID: "test", StartOffset: 100, EndOffset: 127}
	_, err = admin.Do("hset", append([]interface{}{key}, rec.HashArgs()...)...)
	require.NoError(t, err)
	_, err = admin.Do("zadd", index, 1, key)
	require.NoError(t, err)
	frontier := &checkpoint.BisyncFrontierSnapshot{RunID: rec.RunID, UnitSeq: 1, Offset: 127}
	checkACL, err := common.String(admin.Do("eval", "return type(redis.acl_check_cmd)", 0))
	require.NoError(t, err)
	deleted, gcErr := checkpoint.SaveBisyncGCFrontierAndDeleteCommits(cli, ns, frontier, []*checkpoint.BisyncCommitRecord{rec})
	if checkACL == "function" {
		require.ErrorContains(t, gcErr, "ZREM")
		require.Zero(t, deleted)
		exists, err := common.Int(admin.Do("exists", key))
		require.NoError(t, err)
		require.Equal(t, 1, exists)
	}

	// Restore the on-disk state left by a previous version that deleted the hash first.
	_, err = admin.Do("del", key)
	require.NoError(t, err)
	_, err = admin.Do("zadd", index, 1, key)
	require.NoError(t, err)
	_, err = admin.Do("acl", "setuser", user, "-eval")
	require.NoError(t, err)
	recoverAndCheckIndex := func(want int) {
		t.Helper()
		recovered, _, err := checkpoint.LoadBisyncRecoveryFrontier(cli, ns, []uint16{0}, []string{rec.RunID}, nil)
		require.NoError(t, err)
		require.NotNil(t, recovered)
		require.Equal(t, frontier.Offset, recovered.Offset)
		size, err := common.Int(admin.Do("zcard", index))
		require.NoError(t, err)
		require.Equal(t, want, size)
	}
	recoverAndCheckIndex(1)
	_, err = admin.Do("acl", "setuser", user, "+eval", "+zrem")
	require.NoError(t, err)
	recoverAndCheckIndex(0)
}
