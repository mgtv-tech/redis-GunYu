package log

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/stretchr/testify/require"
)

func TestCommandLogKeepsFailureReasonAndLevel(t *testing.T) {
	old, sug := glogger, sugar
	defer func() { glogger, sugar = old, sug }()
	enabled := true
	cfg := config.LogConfig{Caller: &enabled, Func: &enabled}
	require.ErrorIs(t, InitLog(cfg), ErrNoHandler)
	path := filepath.Join(t.TempDir(), "sync.log")
	cfg.Handler.File = &config.LogHandlerFileConfig{FileName: path}
	cfg.LevelStr = "invalid"
	require.Error(t, InitLog(cfg))
	cfg.LevelStr = "warn"
	cfg.StacktraceLevelStr = "invalid"
	require.Error(t, InitLog(cfg))
	cfg.StacktraceLevelStr = "error"
	require.NoError(t, InitLog(cfg))
	l := WithLogger("[peer] ")
	l.Debugf("hidden-debug")
	l.Log(nil, "hidden-success")
	l.Warnf("retry %d", 2)
	l.Log(errors.New("offline"), "failed to renew %s", "lease")
	l.LogIfError(nil, "ignored")
	l.LogIfError(errors.New("offline"), "resign")
	require.NoError(t, Sync())
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	log := string(data)
	require.Contains(t, log, "[peer] retry 2")
	require.Contains(t, log, "[peer] failed to renew lease")
	require.Contains(t, log, "[peer] resign")
	require.Contains(t, log, "offline")
	require.NotContains(t, log, "hidden-")
	require.NotContains(t, log, "ignored")
}
