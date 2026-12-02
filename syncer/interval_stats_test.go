package syncer

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/mgtv-tech/redis-GunYu/pkg/log"
	"github.com/stretchr/testify/require"
)

type intervalLogger struct {
	log.Logger
	lines   chan string
	release chan struct{}
	ctx     context.Context
}

func (l intervalLogger) Infof(f string, args ...interface{}) {
	select {
	case l.lines <- fmt.Sprintf(f, args...):
	case <-l.ctx.Done():
		return
	}
	select {
	case <-l.release:
	case <-l.ctx.Done():
	}
}
func TestReplayStatsReportDeltaPerInterval(t *testing.T) {
	ro := newReplyTestOutput()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	l := intervalLogger{Logger: ro.logger, lines: make(chan string), release: make(chan struct{}), ctx: ctx}
	ro.logger = l
	ro.cfg.Stats.DisableLog = false
	ro.cfg.Stats.LogInterval = time.Millisecond
	ro.stats(ctx)
	for _, row := range []string{"stats : filterCmd(0), sendCmd(0)", "stats : filterCmd(3), sendCmd(6)", "stats : filterCmd(0), sendCmd(0)"} {
		select {
		case got := <-l.lines:
			require.Equal(t, row, got)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		if row == "stats : filterCmd(0), sendCmd(0)" {
			ro.filterCounterRt.Add(3)
			ro.sendCounterRt.Add(6)
		}
		select {
		case l.release <- struct{}{}:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}
