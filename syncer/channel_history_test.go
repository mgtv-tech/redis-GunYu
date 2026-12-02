package syncer

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mgtv-tech/redis-GunYu/config"
	usync "github.com/mgtv-tech/redis-GunYu/pkg/sync"
	"github.com/stretchr/testify/require"
)

func TestStoreChannelReopensOnlyMatchingHistory(t *testing.T) {
	dir := t.TempDir()
	cfg := config.GetSyncerConfig()
	prev := cfg.Channel
	defer func() { cfg.Channel = prev }()
	cfg.Channel = &config.ChannelConfig{Storer: &config.StorerConfig{DirPath: dir, MaxSize: 1 << 20, LogSize: 4096}}
	c := NewChannel(*cfg.Channel, "orders")
	sp, err := c.StartPoint([]string{"missing"})
	require.NoError(t, err)
	require.Equal(t, "?", sp.RunId)
	require.NoError(t, c.SetRunId("r"))
	w, err := c.NewRdbWriter(strings.NewReader("hello"), 127, 5)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	w.Start()
	require.NoError(t, w.Wait(ctx))
	require.NoError(t, w.Close())
	require.NoError(t, c.Close())
	c = NewChannel(*cfg.Channel, "orders")
	defer c.Close()
	sp, err = c.StartPoint([]string{"?", "r"})
	require.NoError(t, err)
	require.EqualValues(t, 127, sp.Offset)
	require.Equal(t, "r", c.RunId())
	latest, err := c.StartPoint(nil)
	require.NoError(t, err)
	require.Equal(t, sp, latest)
	require.False(t, c.IsValidOffset(Offset{RunId: "other", Offset: 127}))
	require.True(t, c.IsValidOffset(Offset{RunId: "r", Offset: 127}))
	lo, hi := c.GetOffsetRange("other")
	require.EqualValues(t, -1, lo)
	require.EqualValues(t, -1, hi)
	off, size := c.GetRdb("other")
	require.EqualValues(t, -1, off)
	require.EqualValues(t, -1, size)
	off, size = c.GetRdb("r")
	require.EqualValues(t, 127, off)
	require.EqualValues(t, 5, size)
	reader, err := c.NewReader(Offset{RunId: "r", Offset: -1})
	require.NoError(t, err)
	wait := usync.NewWaitCloser(nil)
	reader.Start(wait)
	data := make([]byte, 5)
	_, err = io.ReadFull(reader.IoReader(), data)
	reader.Close()
	wait.Close(nil)
	require.NoError(t, err)
	require.Equal(t, "hello", string(data))
	require.NoError(t, c.DelRunId("r"))
	require.NoDirExists(t, filepath.Join(dir, "r"))
	// A non-directory in the history path must propagate the filesystem error.
	require.NoError(t, os.WriteFile(filepath.Join(dir, "blocked"), nil, 0600))
	require.Error(t, c.SetRunId("blocked/nested"))
	_, err = c.StartPoint([]string{"blocked/nested"})
	require.Error(t, err)
}

type historyObserver struct{ states []SyncState }

func (o *historyObserver) Update(s SyncState) { o.states = append(o.states, s) }
func TestResetReplacesSyncStateNotifications(t *testing.T) {
	sm := NewSyncFiniteStateMachine()
	ob := &historyObserver{}
	sm.AddObserver(ob)
	before := sm.StateNotify(SyncStateFullSyncing)
	last := sm.StateNotify(SyncStateIncrSynced)
	sm.SetState(SyncStateFullSynced)
	require.Equal(t, SyncStateFullSynced, sm.State())
	<-before
	select {
	case <-last:
		t.Fatal("incremental stage was released early")
	default:
	}
	sm.Reset()
	<-last
	require.Equal(t, SyncStateStarted, sm.State())
	select {
	case <-sm.StateNotify(SyncStateStarted):
		t.Fatal("new run inherited old notification")
	default:
	}
	sm.SetState(SyncStateIncrSyncing)
	require.Equal(t, []SyncState{SyncStateFullSynced, SyncStateIncrSyncing}, ob.states)
}
