package cmd

import (
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/syncer"
	"github.com/stretchr/testify/require"
)

func TestSyncCommandStartsAndReleasesLeadership(t *testing.T) {
	for _, ha := range []bool{false, true} {
		t.Run(fmt.Sprintf("ha=%t", ha), func(t *testing.T) {
			src, dst := miniredis.RunT(t), miniredis.RunT(t)
			src.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
				if strings.EqualFold(cmd, "INFO") {
					p.WriteBulk("role:master\r\nmaster_replid:source-id\r\nmaster_replid2:previous\r\n")
					return true
				}
				return false
			})
			port, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			addr := port.Addr().String()
			require.NoError(t, port.Close())
			dir := t.TempDir()
			yaml := fmt.Sprintf("server: {listen: %q, initialPaused: true}\ninput: {redis: {addresses: [%q], type: standalone, version: '7.4.1'}}\noutput: {redis: {addresses: [%q], type: standalone, version: '7.4.1'}}\nchannel: {storer: {dirPath: %q}}\n", addr, src.Addr(), dst.Addr(), dir)
			if ha {
				yaml += "cluster: {groupName: election, leaseTimeout: 3s}\n"
			}
			path := filepath.Join(dir, "sync.yaml")
			require.NoError(t, os.WriteFile(path, []byte(yaml), 0600))
			cfg := config.GetSyncerConfig()
			old := *cfg
			*cfg = config.SyncConfig{}
			t.Cleanup(func() { *cfg = old })
			require.NoError(t, config.InitSyncerConfig(path))
			sc := NewSyncerCmd()
			done := make(chan struct{})
			var runErr error
			go func() { defer close(done); runErr = sc.Run() }()
			t.Cleanup(func() {
				sc.Stop()
				select {
				case <-done:
				case <-time.After(5 * time.Second):
					t.Error("command failed to exit")
				}
			})
			transport := &http.Transport{DisableKeepAlives: true}
			c := &http.Client{Transport: transport, Timeout: time.Second}
			defer transport.CloseIdleConnections()
			base := "http://" + addr
			require.Eventually(t, func() bool {
				resp, err := c.Get(base + "/syncer/status")
				if err != nil {
					return false
				}
				defer resp.Body.Close()
				var entries []struct{ Input, State, Role string }
				return json.NewDecoder(resp.Body).Decode(&entries) == nil && len(entries) == 1 && entries[0].Input == src.Addr() && entries[0].State == "pause" && entries[0].Role == "leader"
			}, 5*time.Second, 10*time.Millisecond)
			if ha {
				key := fmt.Sprintf("%s/election/input-election/%s/", config.NamespacePrefixKey, src.Addr())
				peer, err := src.Get(key)
				require.NoError(t, err)
				require.Equal(t, addr, peer)
			}
			if !ha {
				previous := sc.getSyncer(src.Addr())
				resp, err := c.Post(base+"/syncer/restart", "text/plain", nil)
				require.NoError(t, err)
				resp.Body.Close()
				require.Equal(t, http.StatusOK, resp.StatusCode)
				require.ErrorIs(t, previous.wait.Error(), syncer.ErrRestart)
				require.Eventually(t, func() bool {
					now := sc.getSyncer(src.Addr())
					return now.sync != nil && now.sync != previous.sync && now.sync.State() == syncer.SyncerStatePause
				}, 6*time.Second, 15*time.Millisecond)
			}
			for _, path := range []string{"/debug/health", "/syncer/config?format=json", "/syncer/config", cfg.Server.MetricRoutePath} {
				resp, err := c.Get(base + path)
				require.NoError(t, err)
				body, err := io.ReadAll(resp.Body)
				resp.Body.Close()
				require.NoError(t, err)
				require.Equal(t, 200, resp.StatusCode)
				if strings.HasPrefix(path, "/syncer/config") {
					require.Contains(t, string(body), dst.Addr())
				}
			}
			require.NoError(t, sc.Stop())
			select {
			case <-done:
				require.NoError(t, runErr)
			case <-time.After(4 * time.Second):
				t.Fatal("timeout during shutdown")
			}
			require.Empty(t, src.Keys())
			_, err = c.Get(base + "/debug/health")
			require.Error(t, err)
		})
	}
}

func TestControlListenerBindFailureRetainsCause(t *testing.T) {
	sc := controlCommand(t)
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer occupied.Close()
	config.GetSyncerConfig().Server.Listen = occupied.Addr().String()
	sc.startServer()
	require.True(t, sc.waitCloser.IsClosed())
	var bind *net.OpError
	require.ErrorAs(t, sc.waitCloser.Error(), &bind)
	require.Equal(t, "listen", bind.Op)
	require.Nil(t, sc.httpSvr)
	require.Nil(t, sc.grpcSvr)
	sc.stopServer()
	// The original owner continues serving the claimed port.
	conn, err := net.DialTimeout("tcp", occupied.Addr().String(), time.Second)
	require.NoError(t, err)
	conn.Close()
}
