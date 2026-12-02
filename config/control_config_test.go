package config

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

func TestControlPlaneLeaseConfigFromYAML(t *testing.T) {
	for _, tc := range []struct {
		name, lease, renew string
		ttl, interval      int
	}{
		{"defaults", "0s", "0s", 10, 3}, {"short", "1s", "1ms", 3, 1}, {"long", "700s", "500s", 600, 200}, {"custom", "12s", "2s", 12, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := fmt.Sprintf("groupName: pair\nleaseTimeout: %s\nleaseRenewInterval: %s\nmetaEtcd: {endpoints: ['127.0.0.1:1']}\n", tc.lease, tc.renew)
			var cfg ClusterConfig
			require.NoError(t, yaml.Unmarshal([]byte(raw), &cfg))
			require.NoError(t, cfg.fix())
			require.Equal(t, tc.ttl, cfg.MetaEtcd.Ttl)
			require.Equal(t, time.Duration(tc.ttl)*time.Second, cfg.LeaseTimeout)
			want := time.Duration(tc.interval) * time.Second
			if tc.name == "defaults" {
				want = cfg.LeaseTimeout / 3
			}
			require.Equal(t, want, cfg.LeaseRenewInterval)
			require.Positive(t, cfg.MetaEtcd.DialTimeout)
		})
	}
	for _, cfg := range []*ClusterConfig{{}, {GroupName: "pair", MetaEtcd: &EtcdConfig{}}} {
		require.ErrorIs(t, cfg.fix(), ErrInvalidConfig)
	}
}

func TestRDBCommandConfigurationFailures(t *testing.T) {
	old := rdbCfg
	t.Cleanup(func() { rdbCfg = old })
	for _, tc := range []struct{ name, body, want string }{
		{"missing_action", "rdbPath: data.rdb", "no action"},
		{"missing_path", "action: load", "no rdb path"},
		{"unknown_action", "action: unknown\nrdbPath: data.rdb", "unknown rdb action"},
		{"missing_target", "action: load\nrdbPath: data.rdb", "no redis configuration"},
		{"missing_address", "action: load\nrdbPath: data.rdb\nload: {redis: {type: standalone}}", "no redis address"},
		{"invalid_module", "action: print\nrdbPath: data.rdb\nprint: {moduleAuxPolicy: unknown}", "moduleAuxPolicy"},
		{"print", "action: print\nrdbPath: data.rdb\nprint: {moduleAuxPolicy: skip}", ""},
		{"load", "action: load\nrdbPath: data.rdb\nload: {redis: {type: standalone, addresses: ['127.0.0.1:1']}}", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rdbCfg = &RdbCmdConfig{}
			path := filepath.Join(t.TempDir(), "rdb.yaml")
			require.NoError(t, os.WriteFile(path, []byte(tc.body), 0600))
			err := InitRdbConfig(path)
			if tc.want != "" {
				require.ErrorIs(t, err, ErrInvalidConfig)
				require.ErrorContains(t, err, tc.want)
				return
			}
			require.NoError(t, err)
			require.Equal(t, "data.rdb", rdbCfg.RdbPath)
			if tc.name == "print" {
				require.Equal(t, "skip", rdbCfg.Print.ModuleAuxPolicy)
			} else {
				require.Equal(t, "127.0.0.1:1", rdbCfg.Load.Redis.Address())
				require.Positive(t, rdbCfg.Load.Replay.ReplayRdbParallel)
			}
		})
	}
}

func TestCommandLineSlotFiltersPreserveRoutingScope(t *testing.T) {
	fs := flag.NewFlagSet("scope", flag.ContinueOnError)
	var slots DoubleSliceUint16
	var dbs SliceInt
	var keys SliceString
	fs.Var(&slots, "slots", "slot ranges")
	fs.Var(&dbs, "dbs", "selected databases")
	fs.Var(&keys, "keys", "selected keys")
	require.NoError(t, fs.Parse([]string{"-slots", "[0,10],[42],[16000,16383]", "-dbs", "1,5", "-keys", "orders:,users:"}))
	require.Equal(t, DoubleSliceUint16{{0, 10}, {42}, {16000, 16383}}, slots)
	require.Equal(t, SliceInt{1, 5}, dbs)
	require.Equal(t, SliceString{"orders:", "users:"}, keys)
	require.Error(t, fs.Set("slots", "[one,2]"))
	require.Error(t, fs.Set("dbs", "invalid"))
}

func TestSelectedInputRoleFromConfiguration(t *testing.T) {
	for _, tc := range []struct {
		name string
		role RedisRole
	}{{"master", RedisRoleMaster}, {"slave", RedisRoleSlave}, {"all", RedisRoleAll}} {
		var r RedisRole
		require.NoError(t, yaml.Unmarshal([]byte(tc.name), &r))
		require.Equal(t, tc.role, r)
		require.Equal(t, tc.name, r.String())
		var cli RedisRole
		cli.Parse(tc.name)
		require.Equal(t, r, cli)
	}
	for _, bad := range []string{"[master]", "unknown"} {
		var r RedisRole
		require.Error(t, yaml.Unmarshal([]byte(bad), &r))
	}
	for _, backend := range []string{ChannelTypeMemory, ChannelTypeStorer} {
		c := &ChannelConfig{Type: backend, Memory: &MemoryConfig{MaxSize: 100}, Storer: &StorerConfig{MaxSize: 100}}
		clone := c.Clone()
		clone.SetBackendMaxSize(50)
		require.EqualValues(t, 100, c.BackendMaxSize())
		require.EqualValues(t, 50, clone.BackendMaxSize())
	}
}

func TestControlListenerConfigurationRejectsUnusableAddresses(t *testing.T) {
	for _, addr := range []string{"localhost", "127.0.0.1:xyz"} {
		c := ServerConfig{Listen: addr}
		require.ErrorIs(t, c.fix(), ErrInvalidConfig)
	}
	c := ServerConfig{Listen: "127.0.0.1:14000", MetricRoutePath: "metrics", CheckRedisTypologyTicker: time.Millisecond}
	require.NoError(t, c.fix())
	require.Equal(t, 14000, c.ListenPort)
	require.Equal(t, c.Listen, c.ListenPeer)
	require.Equal(t, "/metrics", c.MetricRoutePath)
	require.Equal(t, time.Second, c.CheckRedisTypologyTicker)
}
