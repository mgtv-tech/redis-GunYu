package cmd

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/stretchr/testify/require"
)

func TestRDBLoadAppliesSnapshotAndPreservesUnrelatedData(t *testing.T) {
	db := miniredis.RunT(t)
	require.NoError(t, db.Set("untouched", "before"))
	enabled := false
	redis := standaloneTestRedis(db.Addr())
	redis.Version = "7.4.1"
	cfg := &config.RdbCmdLoad{Redis: &redis, Replay: config.ReplayConfig{KeyExists: "replace", TargetDb: -1, ReplayRdbParallel: 1, ReplayRdbEnableRestore: &enabled}}
	c := NewRdbCmd()
	defer c.Stop()
	file := filepath.Join(t.TempDir(), "source.rdb")
	require.ErrorIs(t, c.Load(file, cfg), os.ErrNotExist)
	payload := append([]byte("REDIS0009"), 0xfe, 0, 0, 1, 'k', 1, '7', 0xff)
	payload = append(payload, make([]byte, 8)...)
	require.NoError(t, os.WriteFile(file, payload, 0600))
	require.NoError(t, c.Load(file, cfg))
	value, err := db.Get("k")
	require.NoError(t, err)
	require.Equal(t, "7", value)
	value, err = db.Get("untouched")
	require.NoError(t, err)
	require.Equal(t, "before", value)
}
