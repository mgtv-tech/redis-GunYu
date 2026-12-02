package syncer

import (
	"context"
	"testing"

	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/checkpoint"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/stretchr/testify/require"
)

func TestBisyncRestartBeforeAndAfterLateCommit(t *testing.T) {
	const (
		runID = "r1"
		slotA = uint16(1)
		slotB = uint16(2)
	)
	for _, mode := range []config.ReplayMode{config.ReplayModePipeline, config.ReplayModeParallel, config.ReplayModeSync} {
		t.Run(string(mode), func(t *testing.T) {
			ctx := context.Background()
			target := newFakeNamespaceRedis()
			name := checkpoint.BisyncCheckpointKeyPrefix + ":late-commit"
			newOutput := func() *RedisOutput {
				out := NewRedisOutput(RedisOutputConfig{
					InputName:                  t.Name(),
					CheckpointName:             name,
					BisyncEnabled:              true,
					EnableResumeFromBreakPoint: true,
					ReplayMode:                 mode,
					Redis: config.RedisConfig{
						Type: config.RedisTypeCluster, ClusterOptions: &config.RedisClusterOptions{},
					},
				})
				out.newRedisConn = func(context.Context) (client.Redis, error) { return target, nil }
				return out
			}
			require.NoError(t, newOutput().setRdbCheckpoint(ctx, runID, 500, config.Version))
			require.NoError(t, checkpoint.SaveBisyncNamespaceMode(target, name, checkpoint.BisyncModeFromReplayMode(mode)))
			ids := []string{runID}
			root, _, err := checkpoint.GetCheckpoint(target, name, ids)
			require.NoError(t, err)
			require.NotNil(t, root)
			require.Equal(t, runID, root.RunId)
			require.EqualValues(t, 500, root.Offset)
			require.Positive(t, root.BisyncGeneration)
			generation := root.BisyncGeneration

			seed := func(slot uint16, seq, start, end int64) (key, index string) {
				t.Helper()
				tag := checkpoint.BisyncSlotTag(slot)
				record := checkpoint.BisyncCommitRecord{
					RunID: runID, Generation: generation, SyncerID: "c4-fixture",
					UnitSeq: seq, StartOffset: start, EndOffset: end, Slot: slot,
					Digest: "digest", MTime: seq,
				}
				if mode.UsesFrontier() {
					record.Key = checkpoint.BisyncCommitRecordKey(name, tag, seq)
					index = checkpoint.BisyncCommitIndexKey(name, tag)
					_, err := target.Do("zadd", index, seq, record.Key)
					require.NoError(t, err)
				} else {
					record.Key = checkpoint.BisyncLatestCheckpointKey(name, tag)
				}
				seedFakeNamespaceHash(t, target, record.Key, record.HashArgs())
				t.Logf("seeded %s: generation=%d slot=%d sequence=%d offsets=%d→%d", record.Key, generation, slot, seq, start, end)
				return record.Key, index
			}
			assertRestart := func(phase string, wantSeq, wantOffset int64) {
				t.Helper()
				out := newOutput()
				sp, err := out.StartPoint(ctx, ids)
				t.Logf("%s: start=%+v sequence=%d generation=%d err=%v",
					phase, sp, out.bisyncSeq.Load(), out.bisyncGeneration.Load(), err)
				require.NoError(t, err)
				require.Equal(t, StartPoint{DbId: 0, RunId: runID, Offset: wantOffset}, sp)
				require.Equal(t, wantSeq, out.bisyncSeq.Load())
				require.Equal(t, generation, out.bisyncGeneration.Load())
			}

			if mode == config.ReplayModeSync {
				seed(slotA, 7, 510, 520)
				seed(slotB, 8, 520, 530)
				assertRestart("latest across distinct slots", 8, 530)
				require.Empty(t, target.zsets, "sync recovery must have no commit index")
				return
			}

			seed(slotA, 1, 500, 510)
			lateKey, lateIndex := seed(slotB, 3, 520, 530)
			assertRestart("first restart, seq2 missing", 1, 510)
			t.Logf("uncovered seq3 after first restart: hash=%v index=%v", target.hashes[lateKey], target.zsets[lateIndex])
			require.Equal(t, "3", target.hashes[lateKey]["unit_seq"])
			require.Equal(t, map[string]float64{lateKey: 3}, target.zsets[lateIndex])
			seed(slotA, 2, 510, 520)
			assertRestart("second restart, seq2 present", 3, 530)
		})
	}
}
