package log

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/stretchr/testify/require"
)

func TestReplayDiagnosticsPreserveStageAndSeverity(t *testing.T) {
	old, sug := glogger, sugar
	defer func() { glogger, sugar = old, sug }()
	file := filepath.Join(t.TempDir(), "replay.log")
	off := false
	require.NoError(t, InitLog(config.LogConfig{LevelStr: "info", Caller: &off, Func: &off, Handler: config.LogHandlerConfig{File: &config.LogHandlerFileConfig{FileName: file}}}))
	Debug("hidden-start")
	Debugf("hidden-offset %d", 9)
	Info("replay started")
	Infof("offset %d", 9)
	Warn("retrying")
	Warnf("retry %d", 2)
	Errorf("failed at %d", 10)
	LogIfError(nil, "hidden-nil")
	LogIfError(errors.New("disconnect"), "send error")
	require.Panics(t, func() { Panic("aborted") })
	require.Panics(t, func() { Panicf("abort offset %d", 10) })
	require.Panics(t, func() { PanicError(errors.New("bad record"), "stop") })
	scoped := (&logger{prefix: "[input]"}).WithPrefix("[replay]")
	require.Panics(t, func() { scoped.Panicf("offset %d", 10) })
	require.NoError(t, Sync())
	b, err := os.ReadFile(file)
	require.NoError(t, err)
	for _, want := range []string{"replay started", "offset 9", "retrying", "retry 2", "failed at 10", "disconnect", "aborted", "abort offset 10", "bad record", "[input][replay]offset 10"} {
		require.Contains(t, string(b), want)
	}
	require.NotContains(t, string(b), "hidden-")
}
