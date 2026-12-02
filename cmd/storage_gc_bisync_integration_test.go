//go:build integration

package cmd

import (
	"fmt"
	"testing"
	"time"

	"github.com/mgtv-tech/redis-GunYu/pkg/redis"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/checkpoint"
	"github.com/stretchr/testify/require"
)

func TestStandaloneGCLeavesUnconfirmedBisyncNamespaceDiscoverable(t *testing.T) {
	for _, mode := range []checkpoint.BisyncMode{checkpoint.BisyncModeSync, checkpoint.BisyncModePipeline} {
		t.Run(string(mode), func(t *testing.T) {
			f := newCheckpointHTTPFixture(t)
			run := fmt.Sprintf("%040x", time.Now().UnixNano())
			ids := []string{run}
			// Register cleanup for our unique alias, then use the real namespace name.
			f.alias(t, run)
			name, err := checkpoint.NewBisyncCheckpointName()
			require.NoError(t, err)
			require.NoError(t, checkpoint.SetCheckpointHash(f.cli, run, name))
			f.seed(t, 0, name, run, 1000, time.Now().Add(-48*time.Hour))
			require.NoError(t, checkpoint.SaveBisyncNamespaceMode(f.cli, name, mode))

			tag := checkpoint.BisyncSlotTag(0)
			pendingKey := checkpoint.BisyncLatestCheckpointKey(name, tag)
			if mode == checkpoint.BisyncModePipeline {
				pendingKey = checkpoint.BisyncGCFrontierKey(name, tag)
			}
			f.ownKey(t, 0, pendingKey)
			pendingField := checkpoint.ReplayPendingPrefix + "1"
			intent := fmt.Sprintf("run=%s generation=1 seq=1 slot=0 offsets=1000..1095 digest=a1 attempt=1", run)
			require.NoError(t, redis.HSet(f.cli, pendingKey, pendingField, intent))
			recover := func(namespace string) error {
				root, _, err := checkpoint.GetCheckpoint(f.cli, namespace, ids)
				if err != nil {
					return err
				}
				if mode == checkpoint.BisyncModeSync {
					_, _, err = checkpoint.LoadBisyncRecoveryLatest(f.cli, namespace, nil, ids, root)
				} else {
					_, _, _, err = checkpoint.LoadBisyncReplayFrontier(f.cli, namespace, nil, ids, root)
				}
				return err
			}
			require.ErrorContains(t, recover(name), "unconfirmed replay")
			f.post(t, "/storage/gc")
			alias, _, err := checkpoint.GetCheckpointHash(f.cli, ids)
			require.NoError(t, err)
			pending, err := redis.HGet(f.cli, pendingKey, pendingField)
			require.NoError(t, err)
			require.Equal(t, intent, pending)
			root, _, err := checkpoint.GetCheckpoint(f.cli, name, ids)
			require.NoError(t, err)
			resolved, err := checkpoint.ResolveOrCreateBisyncCheckpointName(f.cli, ids)
			require.NoError(t, err)
			resumeErr := recover(resolved)
			t.Logf("mode=%s alias_before=%s alias_after=%q root_offset_after=%d pending_still_in_old_namespace=true resolved_after=%s recovered_error=%v",
				mode, name, alias, root.Offset, resolved, resumeErr)
			if alias != name || root.Offset != 1000 || resolved != name {
				t.Errorf("GC detached the namespace of an unconfirmed business transaction")
			}
			require.ErrorContains(t, resumeErr, "unconfirmed replay")
		})
	}
}
