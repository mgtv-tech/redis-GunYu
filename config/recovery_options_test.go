package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

func TestSyncValidationBeforeStartingWorkers(t *testing.T) {
	const base = "input: {redis: {addresses: [source]}, rdbParallel: 2}\noutput: {redis: {type: cluster, addresses: [target]}}\nchannel: {type: memory}\n"
	for _, tc := range []struct {
		name   string
		change func(*SyncConfig)
		want   string
	}{
		{"valid", func(*SyncConfig) {}, ""},
		{"missing_channel", func(c *SyncConfig) { c.Channel = nil }, "channel is nil"},
		{"missing_input_redis", func(c *SyncConfig) { c.Input.Redis = nil }, "input.redis is nil"},
		{"missing_input_seed", func(c *SyncConfig) { c.Input.Redis.Addresses = nil }, "no redis address"},
		{"missing_output_redis", func(c *SyncConfig) { c.Output.Redis = nil }, "output.redis is nil"},
		{"missing_output_seed", func(c *SyncConfig) { c.Output.Redis.Addresses = nil }, "no redis address"},
		{"resume_db", func(c *SyncConfig) {
			v, b := 1, true
			c.Output.Replay.TargetDbCfg = &v
			c.Output.Replay.ResumeFromBreakPoint = &b
		}, "resume from breakpoint"},
		{"cluster_db", func(c *SyncConfig) {
			v, b := 1, false
			c.Output.Replay.TargetDbCfg = &v
			c.Output.Replay.ResumeFromBreakPoint = &b
		}, "targetdb is not 0"},
		{"mapped_db", func(c *SyncConfig) { c.Output.Replay.TargetDbMap = map[int]int{2: 1} }, "targetdb is not 0"},
		{"oversized_batch", func(c *SyncConfig) { c.Output.Replay.BatchBufferSize = 100 << 20 }, "BatchBufferSize"},
		{"invalid_lease", func(c *SyncConfig) { c.Cluster = &ClusterConfig{GroupName: "pair", MetaEtcd: &EtcdConfig{}} }, "endpoint"},
		{"invalid_listener", func(c *SyncConfig) { c.Server.Listen = "host" }, "listen"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var c SyncConfig
			require.NoError(t, yaml.Unmarshal([]byte(base), &c))
			tc.change(&c)
			err := c.fix()
			if tc.want != "" {
				require.ErrorContains(t, err, tc.want)
				return
			}
			require.NoError(t, err)
			require.Equal(t, 2, cap(c.Input.RdbLimiter()))
			require.True(t, c.Input.Redis.IsStandaloneData())
			require.False(t, c.Output.Redis.IsStandaloneData())
		})
	}
}

func TestRediscoveryCloneKeepsSentinelsAndCredentialsIsolated(t *testing.T) {
	data := RedisConfig{Addresses: []string{"primary"}, Type: RedisTypeStandalone, Otype: RedisTypeSentinel, SentinelOptions: &RedisSentinelOptions{MasterName: "active", Password: "original"}}
	require.Equal(t, []string{"primary"}, data.SentinelDiscoveryAddresses())
	seeds := []string{"s1", "s2"}
	data.SetSentinelDiscoveryAddresses(seeds)
	seeds[0] = "changed"
	discover := data.SentinelDiscoveryConfig()
	require.Equal(t, SliceString{"s1", "s2"}, discover.Addresses)
	require.Equal(t, RedisTypeSentinel, discover.Type)
	require.Equal(t, RedisRoleAll, discover.SelectedRole())
	discover.Addresses[0] = "s3"
	discover.SentinelOptions.Password = "rotated"
	require.Equal(t, []string{"s1", "s2"}, data.SentinelDiscoveryAddresses())
	require.Equal(t, "original", data.SentinelOptions.Password)
	require.Equal(t, "primary", data.Address())
}

func TestDefaultDiskChannelCreatesPrivateTempStore(t *testing.T) {
	tmp := t.TempDir()
	t.Setenv("TMPDIR", tmp)
	t.Setenv("TMP", tmp)
	t.Setenv("TEMP", tmp)
	var c ChannelConfig
	require.NoError(t, c.fix())
	require.Equal(t, filepath.Join(os.TempDir(), "redis-gunyu"), filepath.Clean(c.Storer.DirPath))
	require.DirExists(t, c.Storer.DirPath)
	require.EqualValues(t, 50<<30, c.BackendMaxSize())
	require.EqualValues(t, 100<<20, c.Storer.LogSize)
	for _, kind := range []string{ChannelTypeMemory, ChannelTypeStorer} {
		original := ChannelConfig{Type: kind}
		clone := original.Clone()
		require.Zero(t, clone.BackendMaxSize())
		clone.SetBackendMaxSize(123)
		require.EqualValues(t, 123, clone.BackendMaxSize())
		require.Zero(t, original.BackendMaxSize())
	}
}

func TestYAMLReplicationScopeDecoding(t *testing.T) {
	for _, tc := range []struct{ mode, role string }{{"static", "master"}, {"auto", "slave"}, {"dynamic", "prefer_slave"}} {
		var in InputConfig
		require.NoError(t, yaml.Unmarshal([]byte("mode: "+tc.mode+"\nsyncFrom: "+tc.role), &in))
		require.Equal(t, tc.mode, in.Mode.String())
		require.Equal(t, tc.role, in.SyncFrom.String())
	}
	var filter FilterConfig
	require.NoError(t, yaml.Unmarshal([]byte("dbBlacklist: [0, 3]"), &filter))
	require.Equal(t, SliceInt{0, 3}, filter.DbBlacklist)
	for _, dest := range []interface{}{new(InputMode), new(SelNodeStrategy), new(RedisType), new(SliceString), new(SliceInt)} {
		require.Error(t, yaml.Unmarshal([]byte("{unexpected: map}"), dest))
	}
}

func TestConfigFileErrorsKeepOriginalCause(t *testing.T) {
	path := filepath.Join(t.TempDir(), "absent")
	for _, load := range []func(string) error{InitRdbConfig, InitSyncerConfig} {
		require.ErrorIs(t, load(path), os.ErrNotExist)
	}
	require.NoError(t, os.WriteFile(path, []byte("redis: ["), 0600))
	for _, load := range []func(string) error{InitRdbConfig, InitSyncerConfig} {
		require.ErrorContains(t, load(path), "yaml")
	}
}

func TestLogModuleConfigDefaultsAndOverrides(t *testing.T) {
	prev := logCfg
	defer func() { logCfg = prev }()
	logCfg = nil
	require.Equal(t, "[worker] ", LogModuleName("[worker] "))
	logCfg = &LogConfig{}
	require.NoError(t, logCfg.fix())
	require.Equal(t, "[worker] ", LogModuleName("[worker] "))
	*logCfg.ModuleName = false
	require.Empty(t, LogModuleName("[worker] "))
	SetLogLevel(-1)
	require.EqualValues(t, -1, GetLogLevel())
	var nilConfig *SyncConfig
	require.Nil(t, nilConfig.GetLog())
	require.Same(t, logCfg, (&SyncConfig{Log: logCfg}).GetLog())
}
