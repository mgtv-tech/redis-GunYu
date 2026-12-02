package checkpoint

import (
	"errors"
	"testing"
)

func TestNewerBisyncFrontierAfterSequenceReset(t *testing.T) {
	ids := []string{"current", "previous"}
	frontiers := []*BisyncFrontierSnapshot{
		{RunID: "previous", UnitSeq: 99, Offset: 9000, MTime: 99},
		{RunID: "current", UnitSeq: 9, Offset: 100, MTime: 99},
		{RunID: "current", UnitSeq: 1, Offset: 600, MTime: 1},
	}
	// Selection must not depend on slot scan or global-versus-GC reduction order.
	for _, order := range [][]int{{0, 1, 2}, {0, 2, 1}, {1, 0, 2}, {1, 2, 0}, {2, 0, 1}, {2, 1, 0}} {
		var got *BisyncFrontierSnapshot
		for _, i := range order {
			got = NewerBisyncFrontier(got, frontiers[i], ids...)
		}
		if got.RunID != "current" || got.Offset != 600 || got.UnitSeq != 1 {
			t.Fatalf("order %v: %+v", order, got)
		}
	}
}

func TestBisyncRecoveryBaseDoesNotTreatRenamedRootAsNewProgress(t *testing.T) {
	previous := &BisyncFrontierSnapshot{RunID: "previous", Offset: 900, UnitSeq: 9}
	root := &CheckpointInfo{RunId: "current", Offset: 100}
	got := BisyncRecoveryBase(previous, root, []string{"current", "previous"})
	if got != previous {
		t.Fatalf("PSYNC root rename discarded progress: %+v", got)
	}
	current := &BisyncFrontierSnapshot{RunID: "current", Offset: 100, UnitSeq: 1}
	root = &CheckpointInfo{RunId: "previous", Offset: 900}
	got = BisyncRecoveryBase(current, root, []string{"current", "previous"})
	if got != current {
		t.Fatalf("older source history overrode current frontier: %+v", got)
	}
}

func TestRebuildBisyncFrontierAfterSequenceReset(t *testing.T) {
	base := &BisyncFrontierSnapshot{RunID: "r1", Offset: 500}
	stale := &BisyncCommitRecord{RunID: "r1", UnitSeq: 2, EndOffset: 100, MTime: 999}
	fresh := &BisyncCommitRecord{RunID: "r1", UnitSeq: 1, StartOffset: 500, EndOffset: 600, MTime: 1}
	for _, records := range [][]*BisyncCommitRecord{{stale}, {stale, fresh}, {fresh, stale}} {
		got, err := RebuildBisyncFrontier(base, records, "r1")
		if err != nil {
			t.Fatal(err)
		}
		want := int64(500)
		if len(records) > 1 {
			want = 600
		}
		if got.Offset != want {
			t.Fatalf("stale sequence contaminated recovery: %+v", got)
		}
	}
	// A hole in the new sequence must remain a hole; the obsolete seq=2
	// cannot bridge it to a newer committed seq=3.
	third := &BisyncCommitRecord{RunID: "r1", UnitSeq: 3, StartOffset: 700, EndOffset: 800}
	got, err := RebuildBisyncFrontier(base, []*BisyncCommitRecord{stale, fresh, third}, "r1")
	if err != nil || got.UnitSeq != 1 || got.Offset != 600 {
		t.Fatalf("journal gap was skipped: %+v %v", got, err)
	}
}

func TestRebuildBisyncFrontierRejectsNonInitialJournalAfterSequenceReset(t *testing.T) {
	base := &BisyncFrontierSnapshot{RunID: "r1", Offset: 500}
	_, err := RebuildBisyncFrontier(base, []*BisyncCommitRecord{{
		RunID:       "r1",
		UnitSeq:     7,
		StartOffset: 500,
		EndOffset:   600,
	}}, "r1")
	if !errors.Is(err, ErrBisyncJournalGap) {
		t.Fatalf("expected post-RDB journal gap, got %v", err)
	}
}

func TestRebuildBisyncFrontierStopsAtBaseOnPostRdbOutOfOrderCommit(t *testing.T) {
	base := &BisyncFrontierSnapshot{Generation: 1, RunID: "r1", Offset: 500}
	got, err := RebuildBisyncFrontier(base, []*BisyncCommitRecord{{
		Generation:  1,
		RunID:       "r1",
		UnitSeq:     2,
		StartOffset: 520,
		EndOffset:   540,
	}}, "r1")
	if err != nil {
		t.Fatalf("expected recovery to stop at confirmed RDB base, got err=%v", err)
	}
	if got == nil || got.Generation != 1 || got.UnitSeq != 0 || got.Offset != 500 || got.RunID != "r1" {
		t.Fatalf("unexpected recovery frontier: %+v", got)
	}

	// Without a confirmed base in generation 1 (e.g., root rolled back to gen 0),
	// a lone seq=2 must still fail with ErrBisyncJournalGap.
	staleBase := &BisyncFrontierSnapshot{Generation: 0, RunID: "r1", Offset: 50}
	if _, err := RebuildBisyncFrontier(staleBase, []*BisyncCommitRecord{{
		Generation:  1,
		RunID:       "r1",
		UnitSeq:     2,
		StartOffset: 520,
		EndOffset:   540,
	}}, "r1"); !errors.Is(err, ErrBisyncJournalGap) {
		t.Fatalf("expected ErrBisyncJournalGap when base is from older generation, got %v", err)
	}
}

func TestRebuildBisyncFrontierDuplicateOrdering(t *testing.T) {
	records := []*BisyncCommitRecord{
		{RunID: "previous", UnitSeq: 1, EndOffset: 9000, MTime: 999},
		{RunID: "current", UnitSeq: 1, EndOffset: 100, MTime: 999},
		{RunID: "current", UnitSeq: 1, EndOffset: 600, MTime: 2},
		{RunID: "current", UnitSeq: 1, EndOffset: 600, MTime: 1},
	}
	for shift := range records {
		ordered := append(append([]*BisyncCommitRecord{}, records[shift:]...), records[:shift]...)
		got, err := RebuildBisyncFrontier(nil, ordered, "current", "previous")
		if err != nil || got.RunID != "current" || got.Offset != 600 || got.MTime != 2 {
			t.Fatalf("shift %d: frontier=%+v err=%v", shift, got, err)
		}
	}
}
