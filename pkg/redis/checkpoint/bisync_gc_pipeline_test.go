package checkpoint

import (
	"errors"
	"fmt"
	"testing"
	"time"
)

type gcPipelineProbe struct {
	inflight, peak, dispatched, received, waves int
	rtt                                         time.Duration
	ready                                       time.Time
}

type gcPipelineBatcher struct {
	fakeBisyncBatcher
	probe                           *gcPipelineProbe
	dispatchErr, receiveErr, putErr error
}

func (b *gcPipelineBatcher) Put(cmd string, args ...interface{}) error {
	if b.putErr != nil {
		return b.putErr
	}
	return b.fakeBisyncBatcher.Put(cmd, args...)
}
func (b *gcPipelineBatcher) Exec() ([]interface{}, error) {
	return nil, errors.New("GC must dispatch a bounded window before receiving")
}
func (b *gcPipelineBatcher) Dispatch() error {
	if b.dispatchErr != nil {
		return b.dispatchErr
	}
	p := b.probe
	if p.inflight == 0 {
		p.ready = time.Now().Add(p.rtt)
		p.waves++
	}
	p.inflight++
	p.dispatched++
	if p.inflight > p.peak {
		p.peak = p.inflight
	}
	if p.inflight > bisyncGCMaxInFlight {
		return fmt.Errorf("unbounded in-flight GC: %d", p.inflight)
	}
	return nil
}
func (b *gcPipelineBatcher) Receive() ([]interface{}, error) {
	p := b.probe
	if p.inflight == 0 {
		return nil, errors.New("receive before dispatch")
	}
	// All requests in one window share a simulated network round trip.
	if delay := time.Until(p.ready); delay > 0 {
		time.Sleep(delay)
	}
	p.inflight--
	p.received++
	return nil, b.receiveErr
}

func gcPipelineFixture(count int, rtt time.Duration) (*fakeBisyncRedis, []*BisyncCommitRecord, *BisyncFrontierSnapshot, *gcPipelineProbe) {
	p := &gcPipelineProbe{rtt: rtt}
	cli := &fakeBisyncRedis{}
	records := make([]*BisyncCommitRecord, count)
	for i := range records {
		slot, seq := uint16(i), int64(i+1)
		records[i] = &BisyncCommitRecord{Key: BisyncCommitRecordKey("gc-test", BisyncSlotTag(slot), seq), UnitSeq: seq, Slot: slot}
		cli.batchers = append(cli.batchers, &gcPipelineBatcher{probe: p})
	}
	return cli, records, &BisyncFrontierSnapshot{RunID: "r1", UnitSeq: int64(count), Offset: int64(count * 100)}, p
}

func TestBisyncGCPipelinesBoundedWindows(t *testing.T) {
	const count = 512
	cli, records, frontier, p := gcPipelineFixture(count, time.Millisecond)
	start := time.Now()
	deleted, err := SaveBisyncGCFrontierAndDeleteCommits(cli, "gc-test", frontier, records)
	elapsed := time.Since(start)
	if err != nil || deleted != count {
		t.Fatalf("deleted=%d err=%v", deleted, err)
	}
	if p.peak != bisyncGCMaxInFlight || p.waves != count/bisyncGCMaxInFlight || p.inflight != 0 || p.received != count {
		t.Fatalf("unexpected GC pipeline: %+v", p)
	}
	// Structural assertions above are deterministic even under heavy CI load.
	// Report measured latency separately instead of making scheduler speed a gate.
	t.Logf("512 slots, simulated RTT=1ms: %d windows, elapsed=%s (serial RTT floor=512ms)", p.waves, elapsed)
}

func TestBisyncGCPipelineDrainsAfterFailures(t *testing.T) {
	for _, stage := range []string{"put", "dispatch", "receive"} {
		t.Run(stage, func(t *testing.T) {
			const count = bisyncGCMaxInFlight*2 + 3
			cli, records, frontier, p := gcPipelineFixture(count, 0)
			failure := errors.New("injected " + stage + " failure")
			bad := cli.batchers[1].(*gcPipelineBatcher)
			switch stage {
			case "put":
				bad.putErr = failure
			case "dispatch":
				bad.dispatchErr = failure
			case "receive":
				bad.receiveErr = failure
			}
			deleted, err := SaveBisyncGCFrontierAndDeleteCommits(cli, "gc-test", frontier, records)
			if !errors.Is(err, failure) || deleted != count-1 {
				t.Fatalf("deleted=%d err=%v", deleted, err)
			}
			if p.inflight != 0 || p.dispatched != p.received || p.peak > bisyncGCMaxInFlight {
				t.Fatalf("undrained transactions: %+v", p)
			}
			if cli.batcherCall != count {
				t.Fatal("failure prevented independent slots from running")
			}
		})
	}
}

func BenchmarkBisyncGCMultiSlotRTT(b *testing.B) {
	for _, count := range []int{1, 64, 512} {
		b.Run(fmt.Sprintf("slots-%d", count), func(b *testing.B) {
			cli, records, frontier, p := gcPipelineFixture(count, time.Millisecond)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				cli.batcherCall = 0
				for j := range cli.batchers {
					cli.batchers[j] = &gcPipelineBatcher{probe: p}
				}
				if deleted, err := SaveBisyncGCFrontierAndDeleteCommits(cli, "gc-test", frontier, records); err != nil || deleted != count {
					b.Fatalf("deleted=%d err=%v", deleted, err)
				}
			}
			b.ReportMetric(float64(p.waves)/float64(b.N), "RTTs/op")
		})
	}
}
