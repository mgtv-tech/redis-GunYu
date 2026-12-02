package cmd

import (
	"context"
	"errors"
	"runtime"
	"testing"

	"github.com/agiledragon/gomonkey/v2"
	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/log"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
)

/*
 * Linux :
 * go test -c -o testhttp -gcflags="-N -l"
 * mac X86 :
 *   1. go test -c -o testhttp -gcflags="-N -l"
 *   2. printf '\x07' | dd of=testhttp bs=1 seek=160 count=1 conv=notrunc
 *   3. ./testhttp
 *   4. rm ./testhttp
 * mac ARM :
 */

func TestTypologySuite(t *testing.T) {
	if runtime.GOOS != "darwin" || runtime.GOARCH != "arm64" {
		suite.Run(t, new(typologyTestSuite))
	}
}

type typologyTestSuite struct {
	suite.Suite
	inRedis        config.RedisConfig
	outRedis       config.RedisConfig
	cmd            *SyncerCmd
	migrating      int // 1 input, 2 output
	migratingError error
	enableAddShard int
	slotChanged    int
	failover       int // 1 input, 2 output
	slaveHealth    int
}

func (ts *typologyTestSuite) genShards(id string) []*config.RedisClusterShard {

	return []*config.RedisClusterShard{
		{
			Slots: config.RedisSlots{
				Ranges: []config.RedisSlotRange{
					{Left: 0, Right: 100}, {Left: 101, Right: 200},
				},
			},
			Master: config.RedisNode{
				Address: id + "1",
			},
			Slaves: []config.RedisNode{
				{Address: id + "11"}, {Address: id + "111"},
			},
		},
		{
			Slots: config.RedisSlots{
				Ranges: []config.RedisSlotRange{
					{Left: 201, Right: 300}, {Left: 301, Right: 400},
				},
			},
			Master: config.RedisNode{
				Address: id + "2",
			},
			Slaves: []config.RedisNode{
				{Address: id + "22"}, {Address: id + "222"},
			},
		},
	}
}

func (ts *typologyTestSuite) addShard(redisCfg *config.RedisConfig) {
	sd := redisCfg.GetClusterShards()
	sd = append(sd, sd[0])
	redisCfg.SetClusterShards(sd)
}

func (ts *typologyTestSuite) SetupSubTest() {
	ts.cmd = &SyncerCmd{
		logger: log.WithLogger(""),
	}
	ts.inRedis = config.RedisConfig{
		Type:           config.RedisTypeCluster,
		ClusterOptions: &config.RedisClusterOptions{},
	}
	ts.outRedis = ts.inRedis
	shards := ts.genShards("1")
	ts.inRedis.SetClusterShards(shards)
	for _, s := range shards {
		ts.inRedis.Addresses = append(ts.inRedis.Addresses, s.Master.Address)
	}
	shards = ts.genShards("2")
	ts.outRedis.SetClusterShards(shards)
	for _, s := range shards {
		ts.outRedis.Addresses = append(ts.outRedis.Addresses, s.Master.Address)
	}
}

func (ts *typologyTestSuite) SetupTest() {
	// Each suite test owns one set of process-wide patches across its subtests.
	patches := gomonkey.NewPatches()
	ts.T().Cleanup(patches.Reset)
	patches.ApplyFunc(redis.FixTopology, func(redisCfg *config.RedisConfig) error {
		isInput := ts.inRedis.FindNode(redisCfg.Address()) != nil
		if (isInput && ts.enableAddShard == 1) || (!isInput && ts.enableAddShard == 2) {
			ts.addShard(redisCfg)
		}
		if (isInput && ts.failover == 1) || (!isInput && ts.failover == 2) {
			shard := redisCfg.GetClusterShards()[0]
			mt := shard.Master
			shard.Master = shard.Slaves[0]
			shard.Slaves[0] = mt
		}
		if (isInput && ts.slaveHealth == 1) || (!isInput && ts.slaveHealth == 2) {
			redisCfg.GetClusterShards()[0].Slaves[0] = redisCfg.GetClusterShards()[0].Slaves[1]
		}
		if (isInput && ts.slotChanged == 1) || (!isInput && ts.slotChanged == 2) {
			sd := redisCfg.GetClusterShards()
			sd[0].Slots.Ranges[0].Left = 10000
			redisCfg.SetClusterShards(sd)
		}

		return nil
	})

	patches.ApplyFunc(checkMigrating, func(ctx context.Context, redisCfg config.RedisConfig) (bool, error) {
		if ts.migratingError != nil {
			return false, ts.migratingError
		}
		if ts.migrating == 0 {
			return false, nil
		}

		if ts.inRedis.FindNode(redisCfg.Address()) != nil {
			if ts.migrating == 1 {
				return true, nil
			}
		} else {
			if ts.migrating == 2 {
				return true, nil
			}
		}
		return false, ts.migratingError
	})
}

func (ts *typologyTestSuite) SetupSuite() {
}

func (ts *typologyTestSuite) enableMigratingError() {
	ts.migratingError = errors.New("migrating")
}

func (ts *typologyTestSuite) disableMigratingError() {
	ts.migratingError = nil
}

func (ts *typologyTestSuite) TestDiffTypologyShard() {

	ts.Run("txn=true", func() {
		txnMode := true
		ts.False(ts.cmd.diffTypology(context.Background(), true, true, &ts.inRedis, &ts.outRedis,
			txnMode, true, config.SelNodeStrategySlave, true))
		ts.enableAddShard = 1
		ts.True(ts.cmd.diffTypology(context.Background(), true, true, &ts.inRedis, &ts.outRedis,
			txnMode, true, config.SelNodeStrategySlave, false))
		ts.enableAddShard = 0
		ts.False(ts.cmd.diffTypology(context.Background(), true, true, &ts.inRedis, &ts.outRedis,
			txnMode, true, config.SelNodeStrategySlave, false))

		ts.addShard(&ts.inRedis)
		ts.True(ts.cmd.diffTypology(context.Background(), true, true, &ts.inRedis, &ts.outRedis,
			txnMode, true, config.SelNodeStrategySlave, true))
	})

	ts.Run("txn=false", func() {
		txnMode := false
		ts.True(ts.cmd.diffTypology(context.Background(), true, true, &ts.inRedis, &ts.outRedis,
			txnMode, true, config.SelNodeStrategySlave, true))
		ts.enableAddShard = 1
		ts.True(ts.cmd.diffTypology(context.Background(), true, true, &ts.inRedis, &ts.outRedis,
			txnMode, true, config.SelNodeStrategySlave, false))
		ts.enableAddShard = 0
		ts.False(ts.cmd.diffTypology(context.Background(), true, true, &ts.inRedis, &ts.outRedis,
			txnMode, true, config.SelNodeStrategySlave, false))
	})
}

func (ts *typologyTestSuite) TestDiffTypologySyncFrom() {
	ts.Run("txn=true", func() {
		txnMode := true
		ts.False(ts.cmd.diffTypology(context.Background(), true, true, &ts.inRedis, &ts.outRedis,
			txnMode, true, config.SelNodeStrategySlave, true))

		// failover, master is changed
		// // sync from master
		ts.failover = 1
		ts.True(ts.cmd.diffTypology(context.Background(), true, true, &ts.inRedis, &ts.outRedis,
			txnMode, true, config.SelNodeStrategyMaster, true))
		// // sync from slave
		ts.True(ts.cmd.diffTypology(context.Background(), true, true, &ts.inRedis, &ts.outRedis,
			txnMode, true, config.SelNodeStrategySlave, true))
		ts.failover = 0

		// slave is changed
		ts.slaveHealth = 1
		ts.False(ts.cmd.diffTypology(context.Background(), true, true, &ts.inRedis, &ts.outRedis,
			txnMode, true, config.SelNodeStrategyMaster, true))
		ts.True(ts.cmd.diffTypology(context.Background(), true, true, &ts.inRedis, &ts.outRedis,
			txnMode, true, config.SelNodeStrategySlave, true))
		ts.slaveHealth = 0
	})

	ts.Run("txn=false", func() {
		txnMode := false
		ts.False(ts.cmd.diffTypology(context.Background(), true, true, &ts.inRedis, &ts.outRedis,
			txnMode, true, config.SelNodeStrategySlave, false))

		// failover, master is changed
		// // sync from master
		ts.failover = 1
		ts.True(ts.cmd.diffTypology(context.Background(), true, true, &ts.inRedis, &ts.outRedis,
			txnMode, true, config.SelNodeStrategyMaster, false))
		// // sync from slave
		ts.True(ts.cmd.diffTypology(context.Background(), true, true, &ts.inRedis, &ts.outRedis,
			txnMode, true, config.SelNodeStrategySlave, false))
		ts.failover = 0

		// slave is changed
		ts.slaveHealth = 1
		ts.False(ts.cmd.diffTypology(context.Background(), true, true, &ts.inRedis, &ts.outRedis,
			txnMode, true, config.SelNodeStrategyMaster, false))
		ts.True(ts.cmd.diffTypology(context.Background(), true, true, &ts.inRedis, &ts.outRedis,
			txnMode, true, config.SelNodeStrategySlave, false))
		ts.slaveHealth = 0
	})

}

// input shards != output shards
func (ts *typologyTestSuite) TestDiffTypologyInNeOut() {
	txnMode := true
	ts.Run("txn", func() {
		ts.addShard(&ts.inRedis)
		ts.True(ts.cmd.diffTypology(context.Background(), true, true, &ts.inRedis, &ts.outRedis,
			txnMode, true, config.SelNodeStrategySlave, true))
	})

	txnMode = false
	ts.Run("non-txn", func() {
		ts.addShard(&ts.inRedis)
		ts.False(ts.cmd.diffTypology(context.Background(), true, true, &ts.inRedis, &ts.outRedis,
			txnMode, true, config.SelNodeStrategySlave, true))
	})
}

func (ts *typologyTestSuite) TestDiffTypologySlot() {
	txnMode := true
	ts.Run("txn", func() {
		ts.slotChanged = 1
		ts.True(ts.cmd.diffTypology(context.Background(), true, true, &ts.inRedis, &ts.outRedis,
			txnMode, true, config.SelNodeStrategySlave, true))
		ts.False(ts.cmd.diffTypology(context.Background(), true, true, &ts.inRedis, &ts.outRedis,
			txnMode, true, config.SelNodeStrategySlave, false))
		ts.slotChanged = 0
	})

	txnMode = false
	ts.Run("non-txn", func() {
		ts.slotChanged = 1
		ts.False(ts.cmd.diffTypology(context.Background(), true, true, &ts.inRedis, &ts.outRedis,
			txnMode, true, config.SelNodeStrategySlave, true))
		ts.slotChanged = 0
	})
}

func (ts *typologyTestSuite) TestDiffTypologyCheck2() {
	txnMode := true
	ts.Run("restart=true", func() {
		// add shard
		ts.enableAddShard = 1
		ts.True(ts.cmd.diffTypology(context.Background(), true, true, &ts.inRedis, &ts.outRedis,
			txnMode, true, config.SelNodeStrategySlave, true))
		ts.True(ts.cmd.diffTypology(context.Background(), true, true, &ts.inRedis, &ts.outRedis,
			txnMode, true, config.SelNodeStrategySlave, true))
		ts.True(ts.cmd.diffTypology(context.Background(), true, true, &ts.inRedis, &ts.outRedis,
			txnMode, true, config.SelNodeStrategySlave, false))
		ts.enableAddShard = 0

		ts.addShard(&ts.inRedis)
		txnMode = false
		ts.False(ts.cmd.diffTypology(context.Background(), true, true, &ts.inRedis, &ts.outRedis,
			txnMode, true, config.SelNodeStrategySlave, true))
		txnMode = false
		ts.False(ts.cmd.diffTypology(context.Background(), true, true, &ts.inRedis, &ts.outRedis,
			txnMode, true, config.SelNodeStrategySlave, true))
	})
}

func (ts *typologyTestSuite) TestDiffTypologyMigrating() {
	txnMode := true
	ts.Run("txn", func() {
		ts.migrating = 1
		ts.True(ts.cmd.diffTypology(context.Background(), true, true, &ts.inRedis, &ts.outRedis,
			txnMode, true, config.SelNodeStrategySlave, true))
		ts.False(ts.cmd.diffTypology(context.Background(), true, true, &ts.inRedis, &ts.outRedis,
			txnMode, true, config.SelNodeStrategySlave, false))
		ts.enableMigratingError()
		ts.False(ts.cmd.diffTypology(context.Background(), true, true, &ts.inRedis, &ts.outRedis,
			txnMode, true, config.SelNodeStrategySlave, true))
		ts.migrating = 0
		ts.disableMigratingError()

		ts.migrating = 2
		ts.True(ts.cmd.diffTypology(context.Background(), true, true, &ts.inRedis, &ts.outRedis,
			txnMode, true, config.SelNodeStrategySlave, true))
		ts.False(ts.cmd.diffTypology(context.Background(), true, true, &ts.inRedis, &ts.outRedis,
			txnMode, true, config.SelNodeStrategySlave, false))
		ts.enableMigratingError()
		ts.False(ts.cmd.diffTypology(context.Background(), true, true, &ts.inRedis, &ts.outRedis,
			txnMode, true, config.SelNodeStrategySlave, true))
		ts.migrating = 0
		ts.disableMigratingError()
	})

	txnMode = false
	ts.Run("non-txn", func() {
		ts.migrating = 1
		ts.False(ts.cmd.diffTypology(context.Background(), true, true, &ts.inRedis, &ts.outRedis,
			txnMode, true, config.SelNodeStrategySlave, true))
		ts.False(ts.cmd.diffTypology(context.Background(), true, true, &ts.inRedis, &ts.outRedis,
			txnMode, true, config.SelNodeStrategySlave, false))
		ts.enableMigratingError()
		ts.False(ts.cmd.diffTypology(context.Background(), true, true, &ts.inRedis, &ts.outRedis,
			txnMode, true, config.SelNodeStrategySlave, true))
		ts.disableMigratingError()
		ts.migrating = 0
		ts.migrating = 2
		ts.False(ts.cmd.diffTypology(context.Background(), true, true, &ts.inRedis, &ts.outRedis,
			txnMode, true, config.SelNodeStrategySlave, true))
		ts.False(ts.cmd.diffTypology(context.Background(), true, true, &ts.inRedis, &ts.outRedis,
			txnMode, true, config.SelNodeStrategySlave, false))
		ts.enableMigratingError()
		ts.False(ts.cmd.diffTypology(context.Background(), true, true, &ts.inRedis, &ts.outRedis,
			txnMode, true, config.SelNodeStrategySlave, true))
		ts.disableMigratingError()
		ts.migrating = 0
		ts.True(ts.cmd.diffTypology(context.Background(), true, true, &ts.inRedis, &ts.outRedis,
			txnMode, true, config.SelNodeStrategySlave, true))
	})
}

func TestRedisElectionIdentitySentinelIsStable(t *testing.T) {
	cfg := sentinelTestRedis("orders/us", "127.0.0.1:6379", "127.0.0.1:6380")
	first := redisElectionIdentity(cfg, "127.0.0.1:6379")
	second := redisElectionIdentity(cfg, "127.0.0.1:6380")
	assert.Equal(t, "sentinel/orders%2Fus", first)
	assert.Equal(t, first, second)

	standalone := config.RedisConfig{Type: config.RedisTypeStandalone}
	assert.Equal(t, "127.0.0.1:6379", redisElectionIdentity(standalone, "127.0.0.1:6379"))
}

func TestSyncerConfigsSentinelTopologyCombinations(t *testing.T) {
	for _, tc := range []struct {
		name         string
		input        config.RedisConfig
		output       config.RedisConfig
		watchInput   bool
		watchOutput  bool
		inputAddress string
		outputAddr   string
	}{
		{
			name: "sentinel to standalone", input: sentinelTestRedis("source", "127.0.0.1:6379", "127.0.0.1:6380"),
			output: standaloneTestRedis("127.0.0.1:6479"), watchInput: true,
			inputAddress: "127.0.0.1:6380", outputAddr: "127.0.0.1:6479",
		},
		{
			name: "standalone to sentinel", input: standaloneTestRedis("127.0.0.1:6379"),
			output: sentinelTestRedis("target", "127.0.0.1:6479"), watchOutput: true,
			inputAddress: "127.0.0.1:6379", outputAddr: "127.0.0.1:6479",
		},
		{
			name: "sentinel to sentinel", input: sentinelTestRedis("source", "127.0.0.1:6379", "127.0.0.1:6380"),
			output: sentinelTestRedis("target", "127.0.0.1:6479"), watchInput: true, watchOutput: true,
			inputAddress: "127.0.0.1:6380", outputAddr: "127.0.0.1:6479",
		},
		{
			name: "cluster to sentinel", input: clusterTestRedis("127.0.0.1:6379"),
			output: sentinelTestRedis("target", "127.0.0.1:6479"), watchInput: true, watchOutput: true,
			inputAddress: "127.0.0.1:6379", outputAddr: "127.0.0.1:6479",
		},
		{
			name: "sentinel to cluster", input: sentinelTestRedis("source", "127.0.0.1:6379", "127.0.0.1:6380"),
			output: clusterTestRedis("127.0.0.1:6479"), watchInput: true, watchOutput: true,
			inputAddress: "127.0.0.1:6380", outputAddr: "127.0.0.1:6479",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			global := config.GetSyncerConfig()
			previous := *global
			defer func() { *global = previous }()
			replayTransaction := false
			global.Input = &config.InputConfig{
				Redis:    &tc.input,
				Mode:     config.InputModeDynamic,
				SyncFrom: config.SelNodeStrategyPreferSlave,
			}
			global.Output = &config.OutputConfig{
				Redis:  &tc.output,
				Replay: config.ReplayConfig{ReplayTransaction: &replayTransaction},
			}
			global.Channel = &config.ChannelConfig{
				Type:   config.ChannelTypeMemory,
				Memory: &config.MemoryConfig{MaxSize: 1024},
			}

			cmd := &SyncerCmd{logger: log.WithLogger("")}
			cfgs, watchInput, watchOutput, _, err := cmd.syncerConfigs()
			require.NoError(t, err)
			require.Len(t, cfgs, 1)
			assert.Equal(t, tc.watchInput, watchInput)
			assert.Equal(t, tc.watchOutput, watchOutput)
			assert.Equal(t, tc.inputAddress, cfgs[0].Input.Address())
			assert.Equal(t, tc.outputAddr, cfgs[0].Output.Address())
		})
	}
}

func sentinelTestRedis(masterName, master string, replicas ...string) config.RedisConfig {
	cfg := config.RedisConfig{
		Addresses:       config.SliceString{"127.0.0.1:26379", "127.0.0.1:26380"},
		Type:            config.RedisTypeSentinel,
		Otype:           config.RedisTypeSentinel,
		ClusterOptions:  &config.RedisClusterOptions{},
		SentinelOptions: &config.RedisSentinelOptions{MasterName: masterName},
	}
	cfg.SetSentinelDiscoveryAddresses(cfg.Addresses)
	shard := &config.RedisClusterShard{
		Slots:  config.RedisSlots{Ranges: []config.RedisSlotRange{{Left: 0, Right: 16383}}},
		Master: config.RedisNode{Address: master, Role: config.RedisRoleMaster, Health: "online"},
	}
	for _, replica := range replicas {
		shard.Slaves = append(shard.Slaves, config.RedisNode{Address: replica, Role: config.RedisRoleSlave, Health: "online"})
	}
	cfg.SetClusterShards([]*config.RedisClusterShard{shard})
	return cfg
}

func standaloneTestRedis(address string) config.RedisConfig {
	cfg := config.RedisConfig{
		Addresses:      config.SliceString{address},
		Type:           config.RedisTypeStandalone,
		Otype:          config.RedisTypeStandalone,
		ClusterOptions: &config.RedisClusterOptions{},
	}
	cfg.SetClusterShards([]*config.RedisClusterShard{{
		Slots:  config.RedisSlots{Ranges: []config.RedisSlotRange{{Left: 0, Right: 16383}}},
		Master: config.RedisNode{Address: address, Role: config.RedisRoleMaster, Health: "online"},
	}})
	return cfg
}

func clusterTestRedis(address string) config.RedisConfig {
	cfg := standaloneTestRedis(address)
	cfg.Type = config.RedisTypeCluster
	cfg.Otype = config.RedisTypeCluster
	return cfg
}
