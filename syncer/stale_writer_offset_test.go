package syncer

import (
	"bytes"
	"context"
	"strconv"
	"testing"

	"github.com/mgtv-tech/redis-GunYu/pkg/redis/checkpoint"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/stretchr/testify/require"
)

func TestOrdinaryReplayRejectsStaleWriterAcrossOffsets(t *testing.T) {
	// Both writers have read the same boundary before either writes. At the
	// larger offset, an entire RESP batch fits between two float64 values.
	for _, boundary := range []struct {
		name  string
		start int64
	}{
		{"decimal_rollover", 990},
		{"above_float_precision", 1 << 60},
	} {
		for _, db := range []int{0, 2} {
			t.Run(boundary.name+"/db"+strconv.Itoa(db), func(t *testing.T) {
				ctx := context.Background()
				s := confirmationRedis(t)
				cfg := newReplyTestOutput().cfg
				cfg.InputName = t.Name()
				cfg.Redis.Addresses = []string{s.Addr()}
				cfg.EnableResumeFromBreakPoint, cfg.CanTransaction = true, true
				root := checkpoint.CheckpointInfo{Key: cfg.CheckpointName, RunId: "r1", Offset: boundary.start}
				ids := []string{root.RunId}
				s.HSet(root.Key, root.KeyValus()...)
				require.NoError(t, s.Set("balance", "9"))
				require.NoError(t, s.DB(2).Set("balance", "40"))

				openWriter := func(want StartPoint) client.Redis {
					t.Helper()
					out := NewRedisOutput(cfg)
					got, err := out.StartPoint(ctx, ids)
					require.NoError(t, err)
					require.Equal(t, want, got)
					c, err := out.NewRedisConn(ctx)
					require.NoError(t, err)
					t.Cleanup(func() { c.Close() })
					return c
				}
				start := StartPoint{DbId: 0, RunId: root.RunId, Offset: boundary.start}
				winner, stale := openWriter(start), openWriter(start)

				var wire bytes.Buffer
				var batch []cmdExecution
				if db != 0 {
					writeAofCommand(t, &wire, "SELECT", strconv.Itoa(db))
					batch = append(batch, buildSelectCmdExecution(db, start.Offset+int64(wire.Len())))
				}
				writeAofCommand(t, &wire, "INCRBY", "balance", "4")
				end := start.Offset + int64(wire.Len())
				if boundary.start == 1<<60 {
					require.Equal(t, float64(start.Offset), float64(end), "fixture must distinguish an exact offset comparison from a float comparison")
				}
				batch = append(batch, cmdExecution{Cmd: "incrby", Args: []interface{}{[]byte("balance"), []byte("4")}, Db: db, Offset: end})
				_, err := confirmedOrdinaryBatch(winner, root, batch, start.DbId, start.Offset, end)
				require.NoError(t, err)
				if db != 0 {
					// DB 0 still has the old root. Its fence must protect the new
					// root in DB 2 even when a writer starts from the old DB.
					require.Equal(t, strconv.FormatInt(start.Offset, 10), s.HGet(root.Key, root.OffsetKey()))
				}
				require.Equal(t, strconv.FormatInt(end, 10), s.HGet(root.Key, "replay_confirmed:"+root.RunId))
				_, err = confirmedOrdinaryBatch(stale, root, batch, start.DbId, start.Offset, end)
				require.ErrorContains(t, err, "replay overlaps confirmed checkpoint "+strconv.FormatInt(end, 10))

				continued := StartPoint{DbId: db, RunId: root.RunId, Offset: end}
				fresh := openWriter(continued)
				wire.Reset()
				writeAofCommand(t, &wire, "INCRBY", "balance", "5")
				next := end + int64(wire.Len())
				offline := []cmdExecution{{Cmd: "incrby", Args: []interface{}{[]byte("balance"), []byte("5")}, Db: db, Offset: next}}
				_, err = confirmedOrdinaryBatch(fresh, root, offline, continued.DbId, continued.Offset, next)
				require.NoError(t, err)
				recovered, err := NewRedisOutput(cfg).StartPoint(ctx, ids)
				require.NoError(t, err)
				require.Equal(t, StartPoint{DbId: db, RunId: root.RunId, Offset: next}, recovered)

				for targetDB, initial := range map[int]int{0: 9, 2: 40} {
					want := initial
					if targetDB == db {
						want += 4 + 5
					}
					got, err := s.DB(targetDB).Get("balance")
					require.NoError(t, err)
					require.Equal(t, strconv.Itoa(want), got)
				}
			})
		}
	}
}
