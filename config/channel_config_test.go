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

type memoryChannelSettings struct {
	Type             string
	MaxSize, LogSize int64
	Stale            time.Duration
}

func loadMemoryChannelSettings(t *testing.T, args []string, load func() error) (memoryChannelSettings, error) {
	t.Helper()
	oldArgs, oldFlags := os.Args, flag.CommandLine
	oldFlagVar, oldSync, oldRDB, oldLog := flagVar, syncCfg, rdbCfg, logCfg
	defer func() {
		os.Args, flag.CommandLine = oldArgs, oldFlags
		flagVar, syncCfg, rdbCfg, logCfg = oldFlagVar, oldSync, oldRDB, oldLog
	}()
	os.Args, flag.CommandLine = args, flag.NewFlagSet("memory-config-test", flag.ContinueOnError)
	flagVar, syncCfg, rdbCfg, logCfg = &Flags{}, &SyncConfig{}, &RdbCmdConfig{}, nil
	if err := load(); err != nil {
		return memoryChannelSettings{}, err
	}
	ch := GetSyncerConfig().Channel
	require.NotNil(t, ch)
	require.NotNil(t, ch.Memory)
	return memoryChannelSettings{ch.Type, ch.Memory.MaxSize, ch.Memory.LogSize, ch.StaleCheckpointDuration}, nil
}

func TestMemoryChannelCLIMatchesYAML(t *testing.T) {
	const yamlBase = `input:
  redis:
    type: standalone
    addresses: ["127.0.0.1:6379"]
output:
  redis:
    type: standalone
    addresses: ["127.0.0.1:6380"]
channel:
  type: %s
`
	for _, tc := range []struct {
		name, backend   string
		max, log, stale string
		want            memoryChannelSettings
		wantErr         string
	}{
		{name: "defaults", backend: "memory", want: memoryChannelSettings{"memory", 512 << 20, 100 << 20, 12 * time.Hour}},
		{name: "capped_and_clamped", backend: "memory", max: "1024", log: "4096", stale: "1m", want: memoryChannelSettings{"memory", 1024, 1024, 5 * time.Minute}},
		{name: "unlimited", backend: "memory", max: "-1", log: "4096", stale: "10m", want: memoryChannelSettings{"memory", -1, 4096, 10 * time.Minute}},
		{name: "unknown_backend", backend: "missing", wantErr: "invalid channel.type"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := []string{"redisGunYu", "-cmd", "sync",
				"-sync.input.redis.addresses", "127.0.0.1:6379", "-sync.input.redis.type", "standalone",
				"-sync.output.redis.addresses", "127.0.0.1:6380", "-sync.output.redis.type", "standalone",
				"-sync.channel.type", tc.backend}
			configText := fmt.Sprintf(yamlBase, tc.backend)
			if tc.max != "" {
				args = append(args, "-sync.channel.memory.maxSize", tc.max,
					"-sync.channel.memory.logSize", tc.log, "-sync.channel.staleCheckpointDuration", tc.stale)
				configText += fmt.Sprintf("  memory:\n    maxSize: %s\n    logSize: %s\n  staleCheckpointDuration: %s\n", tc.max, tc.log, tc.stale)
			}
			path := filepath.Join(t.TempDir(), "sync.yaml")
			require.NoError(t, os.WriteFile(path, []byte(configText), 0600))
			t.Logf("CLI %q\nYAML\n%s", args, configText)
			cli, cliErr := loadMemoryChannelSettings(t, args, LoadFlags)
			file, fileErr := loadMemoryChannelSettings(t, []string{"redisGunYu"}, func() error {
				return InitSyncerConfig(path)
			})
			t.Logf("CLI %+v (%v), YAML %+v (%v)", cli, cliErr, file, fileErr)
			if tc.wantErr != "" {
				require.ErrorContains(t, cliErr, tc.wantErr)
				require.ErrorContains(t, fileErr, tc.wantErr)
				return
			}
			require.NoError(t, cliErr)
			require.NoError(t, fileErr)
			require.Equal(t, tc.want, cli)
			require.Equal(t, tc.want, file)
			require.Equal(t, cli, file)
		})
	}
}

func TestMemoryChannelDecodeFixAndClone(t *testing.T) {
	for _, tc := range []struct {
		name, input string
		max, log    int64
	}{
		{"defaults", "type: memory", 512 << 20, 100 << 20},
		{"log_capped_by_max", "type: memory\nmemory: {maxSize: 1024, logSize: 4096}", 1024, 1024},
		{"unlimited", "type: memory\nmemory: {maxSize: -1, logSize: 32}", -1, 32},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var cfg ChannelConfig
			require.NoError(t, yaml.Unmarshal([]byte(tc.input), &cfg))
			require.NoError(t, cfg.fix())
			require.NotNil(t, cfg.Memory)
			require.Equal(t, tc.max, cfg.Memory.MaxSize, "memory maxSize")
			require.Equal(t, tc.log, cfg.Memory.LogSize, "memory logSize")
			if tc.name == "log_capped_by_max" {
				clone := cfg.Clone()
				clone.SetBackendMaxSize(2048)
				clone.Memory.LogSize = 64
				require.Equal(t, int64(1024), cfg.Memory.MaxSize)
				require.Equal(t, int64(1024), cfg.Memory.LogSize)
				require.Equal(t, int64(2048), clone.Memory.MaxSize)
				require.Equal(t, int64(64), clone.Memory.LogSize)
			}
		})
	}
	t.Run("unknown_backend", func(t *testing.T) {
		var cfg ChannelConfig
		require.NoError(t, yaml.Unmarshal([]byte("type: missing"), &cfg))
		require.Error(t, cfg.fix())
	})
}
