package syncer

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	usync "github.com/mgtv-tech/redis-GunYu/pkg/sync"
	"github.com/stretchr/testify/require"
)

func TestOrdinaryBatchRetainsOffsetsAndNonIdempotentWrites(t *testing.T) {
	for _, pipeline := range []bool{false, true} {
		for _, transaction := range []bool{false, true} {
			t.Run(fmt.Sprintf("pipeline_%t_transaction_%t", pipeline, transaction), func(t *testing.T) {
				s := miniredis.RunT(t)
				ro := newReplyTestOutput()
				ro.cfg.EnableResumeFromBreakPoint = true
				c, err := client.NewRedis(config.RedisConfig{Type: config.RedisTypeStandalone, Addresses: []string{s.Addr()}})
				require.NoError(t, err)
				defer c.Close()
				ro.cfg.BatchCmdCount = 2
				ro.cfg.KeepaliveTicker = 10 * time.Millisecond
				ro.cfg.UpdateCheckpointTicker = 15 * time.Millisecond
				wait := usync.NewWaitCloser(nil)
				q := make(chan cmdExecution, 16)
				end := make(chan error, 1)
				go func() { end <- ro.sendCmdsBatch(wait, c, "run", -1, q, transaction, pipeline) }()
				defer func() {
					wait.Close(nil)
					select {
					case e := <-end:
						require.NoError(t, e)
					case <-time.After(3 * time.Second):
						t.Fatal("batch sender did not stop")
					}
				}()
				q <- cmdExecution{Cmd: "ping", Offset: 20}
				q <- cmdExecution{Cmd: "multi", Offset: 30}
				for i := 0; i < 6; i++ {
					q <- cmdExecution{Cmd: "incrby", Args: []interface{}{[]byte("orders"), []byte("2")}, syncDelayNs: time.Now().UnixNano(), Offset: 31 + int64(i)}
				}
				q <- cmdExecution{Cmd: "exec", Offset: 40}
				require.Eventually(t, func() bool {
					v, _ := s.Get("orders")
					return v == "12" && s.HGet(ro.cfg.CheckpointName, "run_offset") == "40"
				}, 2*time.Second, time.Millisecond)
			})
		}
	}
}

type ordinaryRouteFault struct {
	*fakeReplyRedis
	fail     string
	attempts int
}
type ordinaryFaultBatch struct {
	owner *ordinaryRouteFault
	fakeReplyBatcher
	fail string
}

func (c *ordinaryRouteFault) NewBatcher(bool) common.CmdBatcher {
	return &ordinaryFaultBatch{fail: c.fail, owner: c}
}
func (b *ordinaryFaultBatch) Exec() ([]interface{}, error) {
	b.owner.attempts++
	return nil, common.ErrMove
}
func (b *ordinaryFaultBatch) Dispatch() error {
	b.owner.attempts++
	if b.fail == "dispatch" {
		return errors.New("dispatch closed")
	}
	return nil
}
func (b *ordinaryFaultBatch) Receive() ([]interface{}, error) { return nil, common.ErrAsk }
func TestOrdinaryBatchReportsExhaustedRoute(t *testing.T) {
	for _, tc := range []struct {
		stage   string
		cluster bool
		want    int
	}{{"exec", false, 3}, {"exec", true, 1}, {"dispatch", false, 3}, {"receive", true, 1}} {
		t.Run(fmt.Sprintf("%s_%t", tc.stage, tc.cluster), func(t *testing.T) {
			ro := newReplyTestOutput()
			ro.cfg.CanTransaction = tc.cluster
			if tc.cluster {
				ro.cfg.Redis.Type = config.RedisTypeCluster
			}
			wait := usync.NewWaitCloser(nil)
			defer wait.Close(nil)
			q := make(chan cmdExecution, 1)
			q <- cmdExecution{Cmd: "incr", Args: []interface{}{[]byte("orders")}, Offset: 53}
			c := &ordinaryRouteFault{fakeReplyRedis: &fakeReplyRedis{}, fail: tc.stage}
			timeout := errors.New("sender timed out")
			timer := time.AfterFunc(5*time.Second, func() { wait.Close(timeout) })
			defer timer.Stop()
			err := ro.sendCmdsBatch(wait, c, "r", -1, q, false, tc.stage != "exec")
			if tc.stage == "receive" {
				err = wait.Error()
			}
			require.Error(t, err)
			require.NotErrorIs(t, err, timeout)
			require.Equal(t, tc.want, c.attempts)
		})
	}
}
