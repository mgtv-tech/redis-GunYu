package cmd

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/mgtv-tech/redis-GunYu/config"
	usync "github.com/mgtv-tech/redis-GunYu/pkg/sync"
	"github.com/mgtv-tech/redis-GunYu/syncer"
	"github.com/stretchr/testify/require"
)

func TestHTTPPauseResumeTargetsOnlySelectedInput(t *testing.T) {
	global := config.GetSyncerConfig()
	server, input := global.Server, global.Input
	t.Cleanup(func() { global.Server, global.Input = server, input })
	global.Server.MetricRoutePath = "/metrics"
	global.Server.InitialPaused = false
	global.Input = &config.InputConfig{Redis: &config.RedisConfig{}}

	const first, second = "127.0.0.1:1", "127.0.0.1:2"
	sc := NewSyncerCmd()
	for _, addr := range []string{first, second} {
		sc.newSyncer(syncer.SyncerConfig{
			Input: config.RedisConfig{
				Addresses: []string{addr},
				Type:      config.RedisTypeStandalone,
			},
			Channel: config.ChannelConfig{
				Type:   config.ChannelTypeMemory,
				Memory: &config.MemoryConfig{MaxSize: 1024, LogSize: 256},
			},
		}, nil)
	}
	engine := gin.New()
	sc.httpHandler(engine)

	request := func(method, path string, want int) *httptest.ResponseRecorder {
		t.Helper()
		rec := httptest.NewRecorder()
		engine.ServeHTTP(rec, httptest.NewRequest(method, path, nil))
		require.Equal(t, want, rec.Code, "%s %s: %s", method, path, rec.Body)
		return rec
	}
	assertStates := func(firstState syncer.SyncerState) {
		t.Helper()
		rec := request(http.MethodGet, "/syncer/status", http.StatusOK)
		var entries []struct{ Input, State string }
		require.NoError(t, json.NewDecoder(rec.Body).Decode(&entries))
		require.Len(t, entries, 2)
		states := make(map[string]string)
		for _, entry := range entries {
			states[entry.Input] = entry.State
		}
		require.Equal(t, map[string]string{
			first: firstState.String(), second: syncer.SyncerStateReadyRun.String(),
		}, states)
	}

	for i := 0; i < 2; i++ {
		request(http.MethodPost, "/syncer/pause?inputs="+first, http.StatusOK)
	}
	assertStates(syncer.SyncerStatePause)
	for _, path := range []string{"/syncer/pause", "/syncer/fullsync"} {
		request(http.MethodPost, path, http.StatusBadRequest)
		assertStates(syncer.SyncerStatePause)
	}
	for i := 0; i < 2; i++ {
		request(http.MethodPost, "/syncer/resume?inputs="+first, http.StatusOK)
	}
	assertStates(syncer.SyncerStateReadyRun)
}

func TestHTTPRestartAndStopPublishRunCause(t *testing.T) {
	server := &config.GetSyncerConfig().Server
	path := server.MetricRoutePath
	t.Cleanup(func() { server.MetricRoutePath = path })
	server.MetricRoutePath = "/metrics"

	for _, tc := range []struct {
		name   string
		causes []error
	}{
		{"restart", []error{syncer.ErrRestart, context.Canceled}},
		{"stop", []error{syncer.ErrStopSync}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sc := NewSyncerCmd()
			sc.runWait = usync.NewWaitCloser(nil)
			t.Cleanup(func() { sc.runWait.Close(nil) })
			engine := gin.New()
			sc.httpHandler(engine)
			rec := httptest.NewRecorder()
			engine.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/syncer/"+tc.name, nil))
			require.Equal(t, http.StatusOK, rec.Code)
			select {
			case <-sc.runWait.Done():
				for _, cause := range tc.causes {
					require.ErrorIs(t, sc.runWait.Error(), cause)
				}
			case <-time.After(time.Second):
				t.Fatal("HTTP request did not signal the run")
			}
		})
	}
}
