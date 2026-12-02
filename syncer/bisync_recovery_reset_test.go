package syncer

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/checkpoint"
	redisclient "github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	rediscommon "github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	usync "github.com/mgtv-tech/redis-GunYu/pkg/sync"
)

type interruptedRunIDMapping struct {
	*fakeNamespaceRedis
	fail bool
}

func (c *interruptedRunIDMapping) Do(cmd string, args ...interface{}) (interface{}, error) {
	if c.fail && cmd == "hset" && args[0] == config.CheckpointKeyHashKey {
		c.fail = false
		return nil, context.Canceled
	}
	return c.fakeNamespaceRedis.Do(cmd, args...)
}

func TestSetRunIDRetainsOriginalHistoryOnMappingFailure(t *testing.T) {
	const name = "redis-gunyu-checkpoint-bisync:retry-alias"
	ctx := context.Background()
	cli := &interruptedRunIDMapping{fakeNamespaceRedis: newFakeNamespaceRedis()}
	if err := checkpoint.SetCheckpointHash(cli, "A", name); err != nil {
		t.Fatal(err)
	}
	if err := checkpoint.SetCheckpoint(cli, &checkpoint.CheckpointInfo{
		Key: name, RunId: "A", Offset: 100, BisyncRootRunID: "A", BisyncGeneration: 1,
	}); err != nil {
		t.Fatal(err)
	}
	ro := NewRedisOutput(RedisOutputConfig{CheckpointName: name, RunId: "A", BisyncEnabled: true})
	ro.newRedisConn = func(context.Context) (redisclient.Redis, error) { return cli, nil }
	cli.fail = true
	if err := ro.SetRunId(ctx, "B"); !errors.Is(err, context.Canceled) || ro.cfg.RunId != "A" {
		t.Fatalf("failed update: runID=%q, err=%v", ro.cfg.RunId, err)
	}
	if err := ro.SetRunId(ctx, "B"); err != nil {
		t.Fatal(err)
	}
	ids := []string{"B", "A"}
	cp, id, err := checkpoint.GetCheckpointHash(cli, ids)
	if err != nil || cp != name || id != "B" || ro.cfg.RunId != "B" {
		t.Fatalf("retry mapping: name=%s id=%s active=%s err=%v", cp, id, ro.cfg.RunId, err)
	}
	root, _, err := checkpoint.GetCheckpoint(cli, name, ids)
	if err != nil || root.RunId != "B" || root.BisyncRootRunID != "A" || root.Offset != 100 || root.BisyncGeneration != 1 {
		t.Fatalf("retry root: %+v err=%v", root, err)
	}
}

func TestRdbCheckpointResetsBisyncJournalSequence(t *testing.T) {
	cli := newFakeNamespaceRedis()
	checkpointName := "redis-gunyu-checkpoint-bisync:rdb-sequence-reset"
	ro := NewRedisOutput(RedisOutputConfig{
		InputName:                  "rdb-sequence-reset",
		CheckpointName:             checkpointName,
		BisyncEnabled:              true,
		EnableResumeFromBreakPoint: true,
		ReplayMode:                 config.ReplayModePipeline,
		BatchCmdCount:              4,
		BatchBufferSize:            1024,
		Redis:                      config.RedisConfig{Type: config.RedisTypeStandalone},
	})
	ro.newRedisConn = func(context.Context) (redisclient.Redis, error) { return cli, nil }
	ro.bisyncSeq.Store(6)

	if err := ro.setRdbCheckpoint(context.Background(), "run-1", 500, config.Version); err != nil {
		t.Fatal(err)
	}
	if got := ro.bisyncSeq.Load(); got != 0 {
		t.Fatalf("RDB barrier retained replay-only sequence: got %d want 0", got)
	}
	if got := ro.bisyncOffset.Load(); got != 500 {
		t.Fatalf("unexpected RDB barrier offset: got %d want 500", got)
	}
	cpi, _, err := checkpoint.GetCheckpoint(cli, checkpointName, []string{"run-1"})
	if err != nil || cpi == nil || cpi.Offset != 500 {
		t.Fatalf("unexpected persisted RDB root: checkpoint=%+v err=%v", cpi, err)
	}

	command := redisclient.NewArray()
	for _, arg := range []string{"SET", "user-key", "value"} {
		command.AppendBulkBytes([]byte(arg))
	}
	encoded := redisclient.MustEncodeToBytes(command)
	units := make(chan *bisyncReplayUnit, 1)
	err = ro.parseAofReplayUnits(usync.NewWaitCloser(nil), bufio.NewReader(bytes.NewReader(encoded)), 500, units)
	if !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
	unit := <-units
	if unit.Seq != 1 || unit.StartOffset != 500 || unit.EndOffset != 500+int64(len(encoded)) {
		t.Fatalf("first post-RDB journal is not rooted at seq=1: %+v", unit)
	}
}

// Exercise the actual coordinator and startup/migration readers, including a
// second restart while an untouched slot still has a larger pre-RDB sequence.
func TestBisyncRecoveryAfterRootSequenceReset(t *testing.T) {
	for _, mode := range []config.ReplayMode{config.ReplayModePipeline, config.ReplayModeParallel} {
		for _, changeRun := range []bool{false, true} {
			for _, state := range []string{"journal-only", "gc", "global-and-root-rollback"} {
				t.Run(string(mode)+"/"+state+map[bool]string{false: "/same-run", true: "/new-run"}[changeRun], func(t *testing.T) {
					cli := newFakeNamespaceRedis()
					name, oldRun, runID := "redis-gunyu-checkpoint-bisync:reset", "run-a", "run-a"
					ids := []string{runID}
					if changeRun {
						runID = "run-b"
						ids = []string{runID, oldRun}
					}
					old := &checkpoint.BisyncFrontierSnapshot{Version: config.Version, RunID: oldRun, UnitSeq: 9, Offset: 100, MTime: 999}
					globalKey := checkpoint.BisyncFrontierKey(name)
					oldFenceKey := checkpoint.BisyncGCFrontierKey(name, checkpoint.BisyncSlotTag(1))
					seedFakeNamespaceHash(t, cli, globalKey, old.HashArgs())
					seedFakeNamespaceHash(t, cli, oldFenceKey, old.HashArgs())
					setRoot := func(run string, offset int64) {
						t.Helper()
						if _, err := cli.Do("del", name); err != nil {
							t.Fatal(err)
						}
						if err := checkpoint.SetCheckpoint(cli, &checkpoint.CheckpointInfo{Key: name, RunId: run, Offset: offset, Version: config.Version}); err != nil {
							t.Fatal(err)
						}
					}
					setRoot(runID, 500)
					newOutput := func() *RedisOutput {
						ro := NewRedisOutput(RedisOutputConfig{InputName: "reset-test", CheckpointName: name, BisyncEnabled: true, ReplayMode: mode, Redis: config.RedisConfig{Type: config.RedisTypeCluster, ClusterOptions: &config.RedisClusterOptions{}}})
						ro.newRedisConn = func(context.Context) (redisclient.Redis, error) { return cli, nil }
						return ro
					}
					sp, seq, ok, err := newOutput().bisyncStartPoint(context.Background(), ids)
					if err != nil || !ok || sp.Offset != 500 || seq != 0 {
						t.Fatalf("initial root override: sp=%+v seq=%d ok=%v err=%v", sp, seq, ok, err)
					}
					seedRecord := func(slot uint16, unitSeq, start, end int64, run string) *checkpoint.BisyncCommitRecord {
						t.Helper()
						record := &checkpoint.BisyncCommitRecord{Key: checkpoint.BisyncCommitRecordKey(name, checkpoint.BisyncSlotTag(slot), unitSeq), Version: config.Version, RunID: run, UnitSeq: unitSeq, Slot: slot, StartOffset: start, EndOffset: end, MTime: 1}
						seedFakeNamespaceHash(t, cli, record.Key, record.HashArgs())
						if _, err := cli.Do("zadd", checkpoint.BisyncCommitIndexKey(name, checkpoint.BisyncSlotTag(slot)), unitSeq, record.Key); err != nil {
							t.Fatal(err)
						}
						return record
					}
					// This old journal must not be mistaken for the new generation's seq=2.
					seedRecord(1, 2, 80, 90, oldRun)
					record := seedRecord(2, 1, 500, 600, runID)
					if state != "journal-only" {
						coordinator := newBisyncFrontierCoordinator(cli, globalKey, name, "reset-test", seq, sp.Offset, runID)
						if err := coordinator.onCommitted(record); err != nil {
							t.Fatal(err)
						}
						if err := coordinator.flush(); err != nil {
							t.Fatal(err)
						}
					}
					if state == "global-and-root-rollback" {
						seedFakeNamespaceHash(t, cli, globalKey, old.HashArgs())
						setRoot(oldRun, 50)
					}
					// Migration must see the same position before startup cleanup writes fences.
					s := &syncer{}
					seed, err := s.loadBisyncMigrationSeed(cli, name, ids, checkpoint.BisyncModeFromReplayMode(mode), []uint16{1, 2})
					if err != nil || seed == nil || seed.Offset != 600 || seed.UnitSeq != 1 || seed.RunID != runID {
						t.Fatalf("migration lost committed progress: seed=%+v err=%v", seed, err)
					}
					for restart := 0; restart < 2; restart++ {
						sp, seq, ok, err = newOutput().bisyncStartPoint(context.Background(), ids)
						if err != nil || !ok || sp.Offset != 600 || seq != 1 || sp.RunId != runID {
							t.Fatalf("restart %d lost committed progress: sp=%+v seq=%d ok=%v err=%v", restart, sp, seq, ok, err)
						}
					}
					if cli.hashes[oldFenceKey]["unit_seq"] != "9" {
						t.Fatal("test must retain the untouched old slot fence")
					}
				})
			}
		}
	}
}

func TestBisyncRecoveryPreservesRDBGeneration(t *testing.T) {
	const name = "redis-gunyu-checkpoint-bisync:generation"
	ids := []string{"current", "previous"}
	for _, tc := range []struct {
		name         string
		setRoot      bool
		oldOffset    int64
		rename       bool
		missingFirst bool
	}{
		{"equal RDB offset", true, 500, false, false},
		{"smaller RDB offset", true, 900, false, false},
		{"rolled back root", false, 900, false, false},
		{"rolled back root and missing first commit", false, 900, false, true},
		{"PSYNC renamed root", true, 0, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cli := newFakeNamespaceRedis()
			newOutput := func() *RedisOutput {
				ro := NewRedisOutput(RedisOutputConfig{InputName: "gen", CheckpointName: name, BisyncEnabled: true, EnableResumeFromBreakPoint: true, ReplayMode: config.ReplayModePipeline, Redis: config.RedisConfig{Type: config.RedisTypeCluster, ClusterOptions: &config.RedisClusterOptions{}}})
				ro.newRedisConn = func(context.Context) (redisclient.Redis, error) { return cli, nil }
				return ro
			}
			writer := newOutput()
			run := ids[0]
			if tc.rename {
				run = ids[1]
			}
			if tc.oldOffset > 0 {
				fence := &checkpoint.BisyncFrontierSnapshot{UnitSeq: 9, RunID: ids[1], Offset: tc.oldOffset}
				if err := checkpoint.SaveBisyncFrontierSnapshot(cli, checkpoint.BisyncGCFrontierKey(name, checkpoint.BisyncSlotTag(1)), fence); err != nil {
					t.Fatal(err)
				}
			}
			if err := writer.setRdbCheckpoint(context.Background(), run, 500, config.Version); err != nil {
				t.Fatal(err)
			}
			if err := checkpoint.SetCheckpointHash(cli, run, name); err != nil {
				t.Fatal(err)
			}
			if !tc.setRoot {
				if _, err := cli.Do("del", name); err != nil {
					t.Fatal(err)
				}
				if err := checkpoint.SetCheckpoint(cli, &checkpoint.CheckpointInfo{Key: name, RunId: ids[1], Offset: 50, Version: config.Version}); err != nil {
					t.Fatal(err)
				}
			}
			seq := int64(1)
			if tc.missingFirst {
				seq = 2
			}
			rec := &checkpoint.BisyncCommitRecord{Generation: writer.bisyncGeneration.Load(), Key: checkpoint.BisyncCommitRecordKey(name, checkpoint.BisyncSlotTag(2), seq), RunID: run, UnitSeq: seq, StartOffset: 500, EndOffset: 600, Slot: 2}
			seedFakeNamespaceHash(t, cli, rec.Key, rec.HashArgs())
			if _, err := cli.Do("zadd", checkpoint.BisyncCommitIndexKey(name, checkpoint.BisyncSlotTag(2)), seq, rec.Key); err != nil {
				t.Fatal(err)
			}
			if tc.rename {
				if err := checkpoint.UpdateCheckpoint(cli, name, ids); err != nil {
					t.Fatal(err)
				}
			}
			reader := newOutput()
			migration, err := (&syncer{}).loadBisyncMigrationSeed(cli, name, ids, checkpoint.BisyncModePipeline, []uint16{1, 2})
			if tc.missingFirst {
				if !errors.Is(err, checkpoint.ErrBisyncJournalGap) {
					t.Fatalf("migration skipped missing first commit: %+v %v", migration, err)
				}
			} else if err != nil || migration.Offset != 600 || migration.UnitSeq != 1 || migration.Generation != 1 {
				t.Fatalf("migration: %+v err=%v", migration, err)
			}
			sp, gotSeq, ok, err := reader.bisyncStartPoint(context.Background(), ids)
			if tc.missingFirst {
				if !errors.Is(err, checkpoint.ErrBisyncJournalGap) {
					t.Fatalf("recovery skipped missing first commit: %+v %v", sp, err)
				}
				return
			}
			if err != nil || !ok || sp.Offset != 600 || gotSeq != 1 || reader.bisyncGeneration.Load() != 1 {
				t.Fatalf("restart: %+v seq=%d err=%v", sp, gotSeq, err)
			}
			if err := reader.setRdbCheckpoint(context.Background(), ids[0], 600, config.Version); err != nil {
				t.Fatal(err)
			}
			if reader.bisyncGeneration.Load() != 2 {
				t.Fatal("failed to advance recovered generation")
			}
		})
	}
}

func TestBisyncRecoveryFromFenceWhenRootMissing(t *testing.T) {
	cli := newFakeNamespaceRedis()
	name := "redis-gunyu-checkpoint-bisync:missingroot"
	if err := checkpoint.SaveBisyncNamespaceMode(cli, name, checkpoint.BisyncModeParallel); err != nil {
		t.Fatal(err)
	}
	fence := &checkpoint.BisyncFrontierSnapshot{RunID: "current", UnitSeq: 3, Offset: 600, Generation: 4}
	if err := checkpoint.SaveBisyncFrontierSnapshot(cli, checkpoint.BisyncGCFrontierKey(name, checkpoint.BisyncSlotTag(0)), fence); err != nil {
		t.Fatal(err)
	}
	ro := NewRedisOutput(RedisOutputConfig{InputName: "missing", CheckpointName: name, BisyncEnabled: true, ReplayMode: config.ReplayModeParallel, Redis: config.RedisConfig{Type: config.RedisTypeStandalone}})
	ro.newRedisConn = func(context.Context) (redisclient.Redis, error) { return cli, nil }
	sp, seq, ok, err := ro.bisyncStartPoint(context.Background(), []string{"current"})
	if err != nil || !ok || sp.Offset != 600 || seq != 3 || ro.bisyncGeneration.Load() != 4 {
		t.Fatalf("missing root recovery: %+v seq=%d ok=%t err=%v", sp, seq, ok, err)
	}
}

type recoveryMultiDBRedis struct {
	*fakeNamespaceRedis
	selected uint32
	extraDB  *fakeNamespaceRedis
}

func (cli *recoveryMultiDBRedis) RedisType() config.RedisType { return config.RedisTypeStandalone }
func (cli *recoveryMultiDBRedis) Do(cmd string, args ...interface{}) (interface{}, error) {
	if cmd == "eval" && args[1] == 3 && strings.Contains(args[0].(string), "unpack(fields)") {
		for _, key := range args[3:5] {
			for field := range cli.fakeNamespaceRedis.hashes[key.(string)] {
				if strings.HasPrefix(field, checkpoint.ReplayPendingPrefix) {
					return int64(0), nil
				}
			}
		}
		args = append([]interface{}{args[0], 1, args[2]}, args[6:]...)
	}
	if cmd == "info" {
		return "# Keyspace\r\ndb0:keys=2,expires=0,avg_ttl=0\r\ndb1:keys=1,expires=0,avg_ttl=0\r\n", nil
	}
	if cli.selected != 0 {
		return cli.extraDB.Do(cmd, args...)
	}
	return cli.fakeNamespaceRedis.Do(cmd, args...)
}
func (cli *recoveryMultiDBRedis) SendAndFlush(cmd string, args ...interface{}) error {
	if cmd == "select" {
		cli.selected = args[0].(uint32)
	}
	return nil
}
func (cli *recoveryMultiDBRedis) NewBatcher(pipeline bool) rediscommon.CmdBatcher {
	if cli.selected != 0 {
		return cli.extraDB.NewBatcher(pipeline)
	}
	return cli.fakeNamespaceRedis.NewBatcher(pipeline)
}

func TestBisyncRecoveryReadsSlotEvidenceInDBZero(t *testing.T) {
	for _, mode := range []config.ReplayMode{config.ReplayModeSync, config.ReplayModeParallel} {
		t.Run(string(mode), func(t *testing.T) {
			cli := &recoveryMultiDBRedis{fakeNamespaceRedis: newFakeNamespaceRedis(), extraDB: newFakeNamespaceRedis()}
			const name = "redis-gunyu-checkpoint-bisync:multidb"
			if mode == config.ReplayModeParallel {
				fence := &checkpoint.BisyncFrontierSnapshot{RunID: "run", UnitSeq: 2, Offset: 203, Generation: 7}
				if err := checkpoint.SaveBisyncFrontierSnapshot(cli, checkpoint.BisyncGCFrontierKey(name, checkpoint.BisyncSlotTag(0)), fence); err != nil {
					t.Fatal(err)
				}
			} else {
				latest := &checkpoint.BisyncCommitRecord{RunID: "run", UnitSeq: 2, EndOffset: 203, Generation: 7}
				seedFakeNamespaceHash(t, cli.fakeNamespaceRedis, checkpoint.BisyncLatestCheckpointKey(name, checkpoint.BisyncSlotTag(0)), latest.HashArgs())
			}
			ro := NewRedisOutput(RedisOutputConfig{InputName: "dbs", CheckpointName: name, BisyncEnabled: true, EnableResumeFromBreakPoint: true, ReplayMode: mode, Redis: config.RedisConfig{Type: config.RedisTypeStandalone}})
			ro.newRedisConn = func(context.Context) (redisclient.Redis, error) { return cli, nil }
			for i := 0; i < 16; i++ {
				cli.selected = 1
				sp, seq, ok, err := ro.bisyncStartPoint(context.Background(), []string{"run"})
				if err != nil || !ok || sp.Offset != 203 || seq != 2 || ro.bisyncGeneration.Load() != 7 || cli.selected != 0 {
					t.Fatalf("recovery: %+v seq=%d ok=%t err=%v db=%d", sp, seq, ok, err, cli.selected)
				}
			}
			if err := ro.setRdbCheckpoint(context.Background(), "run", 205, config.Version); err != nil {
				t.Fatal(err)
			}
			if ro.bisyncGeneration.Load() != 8 {
				t.Fatal("RDB reused the surviving slot generation")
			}
		})
	}
}

func TestLegacyBisyncRootRenameAndInterruptedRetry(t *testing.T) {
	const name = "redis-gunyu-checkpoint-bisync:upgrade"
	ids := []string{"current", "previous"}
	for _, interrupted := range []bool{false, true} {
		cli := newFakeNamespaceRedis()
		if err := checkpoint.SetCheckpointHash(cli, ids[1], name); err != nil {
			t.Fatal(err)
		}
		if err := checkpoint.SetCheckpoint(cli, &checkpoint.CheckpointInfo{Key: name, RunId: ids[1], Offset: 100, Version: config.Version}); err != nil {
			t.Fatal(err)
		}
		if interrupted {
			// First attempt has written the new root but not changed the mapping.
			if err := checkpoint.SetCheckpoint(cli, &checkpoint.CheckpointInfo{Key: name, RunId: ids[0], Offset: 100, Version: config.Version, BisyncRootRunID: ids[1]}); err != nil {
				t.Fatal(err)
			}
		}
		if err := checkpoint.UpdateCheckpoint(cli, name, ids); err != nil {
			t.Fatal(err)
		}
		root, _, err := checkpoint.GetCheckpoint(cli, name, ids)
		if err != nil || root.RunId != ids[0] || root.BisyncRootRunID != ids[1] {
			t.Fatalf("retry=%t root=%+v err=%v", interrupted, root, err)
		}
		record := &checkpoint.BisyncCommitRecord{Key: checkpoint.BisyncCommitRecordKey(name, checkpoint.BisyncSlotTag(0), 1), RunID: ids[1], UnitSeq: 1, StartOffset: 100, EndOffset: 200}
		seedFakeNamespaceHash(t, cli, record.Key, record.HashArgs())
		if _, err := cli.Do("zadd", checkpoint.BisyncCommitIndexKey(name, checkpoint.BisyncSlotTag(0)), 1, record.Key); err != nil {
			t.Fatal(err)
		}
		got, _, err := checkpoint.LoadBisyncRecoveryFrontier(cli, name, []uint16{0}, ids, root)
		if err != nil || got == nil || got.Offset != 200 || got.UnitSeq != 1 {
			t.Fatalf("retry=%t frontier=%+v err=%v", interrupted, got, err)
		}
	}
}

func TestLegacyBisyncAmbiguousRootIsRejected(t *testing.T) {
	const name = "redis-gunyu-checkpoint-bisync:ambiguous"
	cli := newFakeNamespaceRedis()
	ids := []string{"current", "previous"}
	root := &checkpoint.CheckpointInfo{Key: name, RunId: ids[0], Offset: 500, Version: config.Version}
	snapshot := &checkpoint.BisyncFrontierSnapshot{RunID: ids[1], UnitSeq: 9, Offset: 900}
	if err := checkpoint.SaveBisyncFrontierSnapshot(cli, checkpoint.BisyncFrontierKey(name), snapshot); err != nil {
		t.Fatal(err)
	}
	if f, _, err := checkpoint.LoadBisyncRecoveryFrontier(cli, name, []uint16{0}, ids, root); !errors.Is(err, checkpoint.ErrBisyncJournalGap) {
		t.Fatalf("ambiguous result: %+v %v", f, err)
	}
}

func TestExplicitBisyncGenerationSupersedesAmbiguousLegacyJournal(t *testing.T) {
	const name = "redis-gunyu-checkpoint-bisync:mixed-generations"
	cli := newFakeNamespaceRedis()
	ids := []string{"current", "previous"}
	root := &checkpoint.CheckpointInfo{Key: name, RunId: ids[0], Offset: 100, Version: config.Version}
	for slot, record := range []*checkpoint.BisyncCommitRecord{
		{RunID: ids[1], UnitSeq: 1, StartOffset: 100, EndOffset: 127},
		{RunID: ids[0], UnitSeq: 1, StartOffset: 500, EndOffset: 600, Generation: 1},
	} {
		record.Slot = uint16(slot)
		tag := checkpoint.BisyncSlotTag(record.Slot)
		record.Key = checkpoint.BisyncCommitRecordKey(name, tag, record.UnitSeq)
		seedFakeNamespaceHash(t, cli, record.Key, record.HashArgs())
		if _, err := cli.Do("zadd", checkpoint.BisyncCommitIndexKey(name, tag), record.UnitSeq, record.Key); err != nil {
			t.Fatal(err)
		}
	}
	frontier, covered, err := checkpoint.LoadBisyncRecoveryFrontier(cli, name, []uint16{0, 1}, ids, root)
	if err != nil || frontier == nil || frontier.Generation != 1 || frontier.Offset != 600 || len(covered) != 1 || covered[0].Generation != 1 {
		t.Fatalf("mixed evidence: frontier=%+v covered=%v err=%v", frontier, covered, err)
	}
}

func TestBisyncInfersMissingModeFromSurvivingJournal(t *testing.T) {
	cli := newFakeNamespaceRedis()
	const name = "redis-gunyu-checkpoint-bisync:missing-mode"
	ids := []string{"run"}
	if err := checkpoint.SetCheckpointHash(cli, ids[0], name); err != nil {
		t.Fatal(err)
	}
	tag := checkpoint.BisyncSlotTag(0)
	rec := &checkpoint.BisyncCommitRecord{Key: checkpoint.BisyncCommitRecordKey(name, tag, 1), RunID: ids[0], Generation: 3, UnitSeq: 1, StartOffset: 100, EndOffset: 150}
	seedFakeNamespaceHash(t, cli, rec.Key, rec.HashArgs())
	if _, err := cli.Do("zadd", checkpoint.BisyncCommitIndexKey(name, tag), 1, rec.Key); err != nil {
		t.Fatal(err)
	}
	s := newTestSyncerForCheckpointMigration()
	newName, err := s.resolveBisyncCheckpointNameWithClient(cli, ids, checkpoint.BisyncModeSync, []uint16{0})
	if err != nil || newName == name {
		t.Fatalf("journal namespace was not migrated: name=%s err=%v", newName, err)
	}
	r, _, err := checkpoint.LoadBisyncLatestStartRecord(cli, newName, []uint16{0}, ids)
	if err != nil || r == nil || r.Generation != 3 || r.EndOffset != 150 {
		t.Fatalf("latest=%+v err=%v", r, err)
	}
}

func TestBisyncRDBBoundarySurvivesBeforeFirstCommitWithResumeDisabled(t *testing.T) {
	const name = "redis-gunyu-checkpoint-bisync:resume-disabled"
	ids := []string{"current", "previous"}
	cli := newFakeNamespaceRedis()
	newOutput := func() *RedisOutput {
		ro := NewRedisOutput(RedisOutputConfig{InputName: "noresume", CheckpointName: name, EnableResumeFromBreakPoint: false, BisyncEnabled: true, ReplayMode: config.ReplayModeParallel, Redis: config.RedisConfig{Type: config.RedisTypeStandalone}})
		ro.newRedisConn = func(context.Context) (redisclient.Redis, error) { return cli, nil }
		return ro
	}
	fence := &checkpoint.BisyncFrontierSnapshot{RunID: ids[1], Offset: 900, UnitSeq: 9, Generation: 2}
	if err := checkpoint.SaveBisyncFrontierSnapshot(cli, checkpoint.BisyncGCFrontierKey(name, checkpoint.BisyncSlotTag(0)), fence); err != nil {
		t.Fatal(err)
	}
	writer := newOutput()
	if _, err := writer.StartPoint(context.Background(), ids); err != nil {
		t.Fatal(err)
	}
	if err := writer.setRdbCheckpoint(context.Background(), ids[0], 500, config.Version); err != nil {
		t.Fatal(err)
	}
	reader := newOutput()
	sp, seq, ok, err := reader.bisyncStartPoint(context.Background(), ids)
	if err != nil || !ok || sp.Offset != 500 || sp.RunId != ids[0] || seq != 0 || reader.bisyncGeneration.Load() != 3 {
		t.Fatalf("restart: %+v seq=%d gen=%d ok=%t err=%v", sp, seq, reader.bisyncGeneration.Load(), ok, err)
	}
}

func TestBisyncSyncMigrationAndStartupPreferSameLegacyRoot(t *testing.T) {
	cli := newFakeNamespaceRedis()
	name := "redis-gunyu-checkpoint-bisync:latest-to-frontier"
	ids := []string{"run"}
	root := &checkpoint.CheckpointInfo{Key: name, RunId: ids[0], Offset: 1000, Version: config.Version}
	if err := checkpoint.SetCheckpoint(cli, root); err != nil {
		t.Fatal(err)
	}
	if err := checkpoint.SetCheckpointHash(cli, ids[0], name); err != nil {
		t.Fatal(err)
	}
	if err := checkpoint.SaveBisyncNamespaceMode(cli, name, checkpoint.BisyncModeSync); err != nil {
		t.Fatal(err)
	}
	latest := &checkpoint.BisyncCommitRecord{RunID: ids[0], UnitSeq: 50, EndOffset: 600}
	seedFakeNamespaceHash(t, cli, checkpoint.BisyncLatestCheckpointKey(name, checkpoint.BisyncSlotTag(0)), latest.HashArgs())
	newOutput := func(name string, mode config.ReplayMode) *RedisOutput {
		ro := NewRedisOutput(RedisOutputConfig{InputName: "migrate", CheckpointName: name, BisyncEnabled: true, ReplayMode: mode, Redis: config.RedisConfig{Type: config.RedisTypeStandalone}})
		ro.newRedisConn = func(context.Context) (redisclient.Redis, error) { return cli, nil }
		return ro
	}
	before, seq, ok, err := newOutput(name, config.ReplayModeSync).bisyncStartPoint(context.Background(), ids)
	if err != nil || !ok || before.Offset != 1000 || seq != 0 {
		t.Fatalf("sync startup: %+v seq=%d ok=%t err=%v", before, seq, ok, err)
	}
	s := newTestSyncerForCheckpointMigration()
	newName, err := s.resolveBisyncCheckpointNameWithClient(cli, ids, checkpoint.BisyncModeParallel, []uint16{0})
	if err != nil || newName == name {
		t.Fatalf("migration: name=%s err=%v", newName, err)
	}
	after, seq, ok, err := newOutput(newName, config.ReplayModeParallel).bisyncStartPoint(context.Background(), ids)
	if err != nil || !ok || after != before || seq != 0 {
		t.Fatalf("migrated startup: before=%+v after=%+v seq=%d ok=%t err=%v", before, after, seq, ok, err)
	}
}

func TestBisyncSyncStartPointAndMigrationPreserveRootRunIDAfterFailover(t *testing.T) {
	ids := []string{"new-run", "old-run"}

	t.Run("sync root after UpdateCheckpoint keeps original RunID while in replid2", func(t *testing.T) {
		cli := newFakeNamespaceRedis()
		name := "redis-gunyu-checkpoint-bisync:sync-failover-root"
		if err := checkpoint.SetCheckpointHash(cli, "old-run", name); err != nil {
			t.Fatal(err)
		}
		if err := checkpoint.SetCheckpoint(cli, &checkpoint.CheckpointInfo{
			Key:              name,
			RunId:            "old-run",
			Offset:           1945,
			Version:          config.Version,
			BisyncGeneration: 1,
			BisyncRootRunID:  "old-run",
		}); err != nil {
			t.Fatal(err)
		}
		if err := checkpoint.UpdateCheckpoint(cli, name, ids); err != nil {
			t.Fatal(err)
		}

		ro := NewRedisOutput(RedisOutputConfig{
			InputName:      "sync-failover",
			CheckpointName: name,
			BisyncEnabled:  true,
			ReplayMode:     config.ReplayModeSync,
			Redis:          config.RedisConfig{Type: config.RedisTypeStandalone},
		})
		ro.newRedisConn = func(context.Context) (redisclient.Redis, error) { return cli, nil }

		sp, seq, ok, err := ro.bisyncStartPoint(context.Background(), ids)
		if err != nil || !ok || sp.RunId != "old-run" || sp.Offset != 1945 || seq != 0 {
			t.Fatalf("expected original RunID while in replid2: sp=%+v seq=%d ok=%t err=%v", sp, seq, ok, err)
		}

		spAged, seq, ok, err := ro.bisyncStartPoint(context.Background(), []string{"new-run"})
		if err != nil || !ok || spAged.RunId != "old-run" || spAged.Offset != 1945 || seq != 0 {
			t.Fatalf("expired origin must force a fresh full sync: sp=%+v seq=%d ok=%t err=%v", spAged, seq, ok, err)
		}
	})

	for _, tc := range []struct {
		name        string
		sourceMode  checkpoint.BisyncMode
		desiredMode checkpoint.BisyncMode
		replayMode  config.ReplayMode
	}{
		{"pipeline_to_sync", checkpoint.BisyncModeParallel, checkpoint.BisyncModeSync, config.ReplayModeSync},
		{"sync_to_pipeline", checkpoint.BisyncModeSync, checkpoint.BisyncModeParallel, config.ReplayModeParallel},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cli := newFakeNamespaceRedis()
			oldName := "redis-gunyu-checkpoint-bisync:migrate-origin-" + tc.name
			if err := checkpoint.SetCheckpointHash(cli, "old-run", oldName); err != nil {
				t.Fatal(err)
			}
			if err := checkpoint.SaveBisyncNamespaceMode(cli, oldName, tc.sourceMode); err != nil {
				t.Fatal(err)
			}
			if tc.sourceMode == checkpoint.BisyncModeSync {
				rec := &checkpoint.BisyncCommitRecord{
					Key:         checkpoint.BisyncLatestCheckpointKey(oldName, checkpoint.BisyncSlotTag(0)),
					RecordType:  "latest",
					Version:     config.Version,
					RunID:       "old-run",
					Generation:  2,
					UnitSeq:     7,
					StartOffset: 1900,
					EndOffset:   1945,
					Slot:        0,
					MTime:       10,
				}
				seedFakeNamespaceHash(t, cli, rec.Key, rec.HashArgs())
			} else {
				if err := checkpoint.SaveBisyncFrontierSnapshot(cli, checkpoint.BisyncFrontierKey(oldName), &checkpoint.BisyncFrontierSnapshot{
					Version:    config.Version,
					RunID:      "old-run",
					Generation: 2,
					UnitSeq:    7,
					Offset:     1945,
					MTime:      10,
				}); err != nil {
					t.Fatal(err)
				}
			}

			s := newTestSyncerForCheckpointMigration()
			newName, err := s.resolveBisyncCheckpointNameWithClient(cli, ids, tc.desiredMode, []uint16{0})
			if err != nil || newName == oldName {
				t.Fatalf("migration failed: newName=%s err=%v", newName, err)
			}

			ro := NewRedisOutput(RedisOutputConfig{
				InputName:      "migrate-origin",
				CheckpointName: newName,
				BisyncEnabled:  true,
				ReplayMode:     tc.replayMode,
				Redis:          config.RedisConfig{Type: config.RedisTypeStandalone},
			})
			ro.newRedisConn = func(context.Context) (redisclient.Redis, error) { return cli, nil }

			sp, seq, ok, err := ro.bisyncStartPoint(context.Background(), ids)
			if err != nil || !ok || sp.RunId != "old-run" || sp.Offset != 1945 || seq != 7 {
				t.Fatalf("migrated startpoint must keep old-run while in replid2: sp=%+v seq=%d ok=%t err=%v", sp, seq, ok, err)
			}
			// Switch back before applying a single AOF byte in the new namespace.
			reverted, err := s.resolveBisyncCheckpointNameWithClient(cli, ids, tc.sourceMode, []uint16{0})
			if err != nil {
				t.Fatal(err)
			}
			ro.cfg.CheckpointName = reverted
			ro.cfg.ReplayMode = config.ReplayMode(tc.sourceMode)
			sp, seq, ok, err = ro.bisyncStartPoint(context.Background(), ids)
			if err != nil || !ok || sp.RunId != "old-run" || sp.Offset != 1945 || seq != 7 {
				t.Fatalf("switching back lost the applied history: sp=%+v seq=%d ok=%t err=%v", sp, seq, ok, err)
			}
			spAged, seq, ok, err := ro.bisyncStartPoint(context.Background(), []string{"new-run"})
			if err != nil || !ok || spAged.RunId != "old-run" || spAged.Offset != 1945 || seq != 0 {
				t.Fatalf("expired migration origin must force a fresh full sync: sp=%+v seq=%d ok=%t err=%v", spAged, seq, ok, err)
			}
		})
	}
}

func TestBisyncSyncRecoveryRejectsOlderHistoryRootOverride(t *testing.T) {
	ids := []string{"current", "previous"}

	t.Run("older history root does not override newer latest", func(t *testing.T) {
		cli := newFakeNamespaceRedis()
		name := "redis-gunyu-checkpoint-bisync:sync-cross-history"
		if err := checkpoint.SetCheckpointHash(cli, "previous", name); err != nil {
			t.Fatal(err)
		}
		if err := checkpoint.SaveBisyncNamespaceMode(cli, name, checkpoint.BisyncModeSync); err != nil {
			t.Fatal(err)
		}
		if err := checkpoint.SetCheckpoint(cli, &checkpoint.CheckpointInfo{
			Key: name, RunId: "previous", Offset: 900, Version: config.Version,
		}); err != nil {
			t.Fatal(err)
		}
		latest := &checkpoint.BisyncCommitRecord{
			Key:         checkpoint.BisyncLatestCheckpointKey(name, checkpoint.BisyncSlotTag(0)),
			RecordType:  "latest",
			Version:     config.Version,
			RunID:       "current",
			UnitSeq:     5,
			StartOffset: 550,
			EndOffset:   600,
			Slot:        0,
			MTime:       10,
		}
		seedFakeNamespaceHash(t, cli, latest.Key, latest.HashArgs())

		// Migration runs before UpdateCheckpoint and must keep current/600.
		s := newTestSyncerForCheckpointMigration()
		seed, err := s.loadBisyncMigrationSeed(cli, name, ids, checkpoint.BisyncModeSync, []uint16{0})
		if err != nil || seed == nil || seed.RunID != "current" || seed.Offset != 600 || seed.UnitSeq != 5 {
			t.Fatalf("migration allowed older history root override: seed=%+v err=%v", seed, err)
		}

		// After UpdateCheckpoint renames root to current (with BisyncRootRunID=previous),
		// normal sync startup must also keep current/600.
		if err := checkpoint.UpdateCheckpoint(cli, name, ids); err != nil {
			t.Fatal(err)
		}
		ro := NewRedisOutput(RedisOutputConfig{
			InputName: "sync-cross", CheckpointName: name, BisyncEnabled: true, ReplayMode: config.ReplayModeSync,
			Redis: config.RedisConfig{Type: config.RedisTypeStandalone},
		})
		ro.newRedisConn = func(context.Context) (redisclient.Redis, error) { return cli, nil }
		sp, seq, ok, err := ro.bisyncStartPoint(context.Background(), ids)
		if err != nil || !ok || sp.RunId != "current" || sp.Offset != 600 || seq != 5 {
			t.Fatalf("sync startup allowed older history root override: sp=%+v seq=%d ok=%t err=%v", sp, seq, ok, err)
		}
	})

	t.Run("ambiguous legacy root without origin is rejected in sync mode", func(t *testing.T) {
		cli := newFakeNamespaceRedis()
		name := "redis-gunyu-checkpoint-bisync:sync-ambiguous"
		if err := checkpoint.SetCheckpoint(cli, &checkpoint.CheckpointInfo{
			Key: name, RunId: "current", Offset: 500, Version: config.Version,
		}); err != nil {
			t.Fatal(err)
		}
		latest := &checkpoint.BisyncCommitRecord{
			Key:         checkpoint.BisyncLatestCheckpointKey(name, checkpoint.BisyncSlotTag(0)),
			RecordType:  "latest",
			Version:     config.Version,
			RunID:       "previous",
			UnitSeq:     9,
			StartOffset: 850,
			EndOffset:   900,
			Slot:        0,
			MTime:       10,
		}
		seedFakeNamespaceHash(t, cli, latest.Key, latest.HashArgs())

		ro := NewRedisOutput(RedisOutputConfig{
			InputName: "sync-ambiguous", CheckpointName: name, BisyncEnabled: true, ReplayMode: config.ReplayModeSync,
			Redis: config.RedisConfig{Type: config.RedisTypeStandalone},
		})
		ro.newRedisConn = func(context.Context) (redisclient.Redis, error) { return cli, nil }
		if sp, seq, ok, err := ro.bisyncStartPoint(context.Background(), ids); !errors.Is(err, checkpoint.ErrBisyncJournalGap) {
			t.Fatalf("expected ErrBisyncJournalGap for ambiguous legacy sync root, got sp=%+v seq=%d ok=%t err=%v", sp, seq, ok, err)
		}
	})
}

func TestBisyncPlainCheckpointUpgradesToBisyncNamespaceAndSelectsDBZero(t *testing.T) {
	t.Run("resolve upgrades plain checkpoint name into bisync namespace", func(t *testing.T) {
		cli := newFakeNamespaceRedis()
		if err := checkpoint.SetCheckpointHash(cli, "r1", config.CheckpointKey); err != nil {
			t.Fatal(err)
		}
		if err := checkpoint.SetCheckpoint(cli, &checkpoint.CheckpointInfo{
			Key: config.CheckpointKey, RunId: "r1", Offset: 300, Version: config.Version,
		}); err != nil {
			t.Fatal(err)
		}

		s := newTestSyncerForCheckpointMigration()
		newName, err := s.resolveBisyncCheckpointNameWithClient(cli, []string{"r2", "r1"}, checkpoint.BisyncModeSync, []uint16{0})
		if err != nil {
			t.Fatalf("upgrade plain checkpoint failed: %v", err)
		}
		if newName == config.CheckpointKey || len(newName) <= len(checkpoint.BisyncCheckpointKeyPrefix)+1 {
			t.Fatalf("expected dedicated bisync namespace, got %q", newName)
		}
		ro := NewRedisOutput(RedisOutputConfig{
			InputName: "upgrade-plain", CheckpointName: newName, BisyncEnabled: true, ReplayMode: config.ReplayModeSync,
			Redis: config.RedisConfig{Type: config.RedisTypeStandalone},
		})
		ro.newRedisConn = func(context.Context) (redisclient.Redis, error) { return cli, nil }
		sp, _, ok, err := ro.bisyncStartPoint(context.Background(), []string{"r2", "r1"})
		if err != nil || !ok || sp.RunId != "r1" || sp.Offset != 300 {
			t.Fatalf("unexpected start point after plain upgrade: sp=%+v ok=%t err=%v", sp, ok, err)
		}
	})

	t.Run("legacy reused plain key with bisync_mode still resets to DB0 and preserves origin", func(t *testing.T) {
		cli := &recoveryMultiDBRedis{fakeNamespaceRedis: newFakeNamespaceRedis(), extraDB: newFakeNamespaceRedis()}
		if err := checkpoint.SetCheckpointHash(cli, "r1", config.CheckpointKey); err != nil {
			t.Fatal(err)
		}
		if err := checkpoint.SaveBisyncNamespaceMode(cli, config.CheckpointKey, checkpoint.BisyncModeSync); err != nil {
			t.Fatal(err)
		}
		if err := checkpoint.SetCheckpoint(cli, &checkpoint.CheckpointInfo{
			Key: config.CheckpointKey, RunId: "r1", Offset: 100, Version: config.Version,
		}); err != nil {
			t.Fatal(err)
		}
		latest := &checkpoint.BisyncCommitRecord{RunID: "r1", UnitSeq: 1, EndOffset: 127}
		seedFakeNamespaceHash(t, cli.fakeNamespaceRedis, checkpoint.BisyncLatestCheckpointKey(config.CheckpointKey, checkpoint.BisyncSlotTag(0)), latest.HashArgs())

		ro := NewRedisOutput(RedisOutputConfig{
			InputName: "reused-plain", CheckpointName: config.CheckpointKey, BisyncEnabled: true, ReplayMode: config.ReplayModeSync,
			Redis: config.RedisConfig{Type: config.RedisTypeStandalone},
		})
		ro.newRedisConn = func(context.Context) (redisclient.Redis, error) { return cli, nil }
		for i := 0; i < 16; i++ {
			cli.selected = 1
			sp, seq, ok, err := ro.bisyncStartPoint(context.Background(), []string{"r1"})
			if err != nil || !ok || sp.Offset != 127 || seq != 1 || cli.selected != 0 {
				t.Fatalf("iter %d missed DB0 latest: sp=%+v seq=%d ok=%t err=%v db=%d", i, sp, seq, ok, err, cli.selected)
			}
		}

		if err := checkpoint.UpdateCheckpoint(cli, config.CheckpointKey, []string{"r2", "r1"}); err != nil {
			t.Fatal(err)
		}
		root, _, err := checkpoint.GetCheckpoint(cli, config.CheckpointKey, []string{"r2", "r1"})
		if err != nil || root.RunId != "r2" || root.BisyncRootRunID != "r1" {
			t.Fatalf("expected BisyncRootRunID preserved on bisync_mode plain key: root=%+v err=%v", root, err)
		}
	})
}
