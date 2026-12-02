//go:build integration

package cmd

import (
	"net/url"
	"testing"
	"time"

	usync "github.com/mgtv-tech/redis-GunYu/pkg/sync"
	"github.com/mgtv-tech/redis-GunYu/syncer"
	"github.com/stretchr/testify/require"
)

type fullSyncRecorder struct {
	syncer.Syncer
	sourceID, cachedID string
	paused             bool
	trace              []string
}

func (r *fullSyncRecorder) Pause() {
	r.trace = append(r.trace, "Pause")
	r.paused = true
}

func (r *fullSyncRecorder) DelRunId() {
	r.trace = append(r.trace, "DelRunId")
	r.cachedID = ""
}

func (r *fullSyncRecorder) RunIds() []string {
	r.trace = append(r.trace, "RunIds")
	return []string{r.sourceID}
}

func (r *fullSyncRecorder) ResetLocalHistory() ([]string, error) {
	r.DelRunId()
	return r.RunIds(), nil
}

func (r *fullSyncRecorder) Resume() {
	r.trace = append(r.trace, "Resume")
	r.paused = false
}

func TestHTTPFullSyncScopesCheckpointReset(t *testing.T) {
	t.Run("selected_only_no_flush", func(t *testing.T) {
		f := newCheckpointHTTPFixture(t)
		add := func(addr, run string) *fullSyncRecorder {
			r := &fullSyncRecorder{sourceID: run, cachedID: run}
			wait := usync.NewWaitCloser(nil)
			t.Cleanup(func() { wait.Close(nil) })
			f.cmd.syncers[addr] = syncerInfo{sync: r, wait: wait}
			return r
		}
		const first = "127.0.0.1:1"
		selected := add(first, f.prefix+"selected")
		other := add("127.0.0.1:2", f.prefix+"other")
		a, b := f.alias(t, selected.sourceID), f.alias(t, other.sourceID)
		now := time.Now()
		f.seed(t, 0, a, selected.sourceID, 200, now)
		f.seed(t, 2, a, selected.sourceID, 100, now)
		f.seed(t, 0, b, other.sourceID, 450, now)
		key1, key2 := f.business(t, "business1", "selected-existing"), f.business(t, "business2", "unrelated")
		f.post(t, "/syncer/fullsync?inputs="+url.QueryEscape(first))
		t.Logf("selected=%v other=%v", selected.trace, other.trace)
		require.Equal(t, []string{"Pause", "DelRunId", "RunIds", "Resume"}, selected.trace)
		require.Empty(t, selected.cachedID)
		require.False(t, selected.paused)
		require.Empty(t, other.trace)
		require.Equal(t, other.sourceID, other.cachedID)
		require.False(t, other.paused)
		require.Empty(t, f.fields(t, 0, a))
		require.Empty(t, f.fields(t, 2, a))
		f.checkRecovery(t, a, selected.sourceID, "?", -1, -1)
		f.checkRecovery(t, b, other.sourceID, other.sourceID, 450, 0)
		f.checkAlias(t, selected.sourceID, a)
		f.checkAlias(t, other.sourceID, b)
		f.checkValue(t, key1, "selected-existing")
		f.checkValue(t, key2, "unrelated")
	})
}
