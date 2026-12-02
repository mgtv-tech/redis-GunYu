package syncer

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis"
	"github.com/stretchr/testify/require"
)

type snapshotHistory struct {
	syncMetaTestChannel
	snapshot bool
	reject   string
}

func (c *snapshotHistory) GetRdb(string) (int64, int64) {
	if c.snapshot {
		return 180, 12
	}
	return -1, -1
}
func (c *snapshotHistory) GetOffsetRange(string) (int64, int64) { return 180, 200 }
func (c *snapshotHistory) DelRunId(id string) error {
	if c.reject == "delete" {
		return errors.New("cannot delete cache")
	}
	return c.syncMetaTestChannel.DelRunId(id)
}
func (c *snapshotHistory) SetRunId(id string) error {
	if c.reject == "set" {
		return errors.New("cannot set cache")
	}
	return c.syncMetaTestChannel.SetRunId(id)
}

func TestResumeHandshakeKeepsUnacceptedOffsets(t *testing.T) {
	local := StartPoint{RunId: "r1", Offset: 200}
	initial := StartPoint{RunId: "?", Offset: -1}
	out := StartPoint{RunId: "r1", Offset: 150}
	for _, tc := range []struct {
		name                      string
		local, out                StartPoint
		valid, snapshot           bool
		reject, reply, id, offset string
	}{
		{"cached_snapshot", local, initial, true, true, "", "+CONTINUE r1\r\n", "r1", "201"},
		{"snapshot_refused", local, initial, true, true, "", "-ERR refused\r\n", "r1", "201"},
		{"snapshot_missing", local, initial, true, false, "", "-ERR refused\r\n", "?", "-1"},
		{"local_refused", local, out, true, false, "", "-ERR refused\r\n", "r1", "201"},
		{"gap_refused", local, out, false, false, "", "-ERR refused\r\n", "r1", "151"},
		{"stale_refused", initial, out, false, false, "", "-ERR refused\r\n", "r1", "151"},
		{"stale_continue", initial, out, false, false, "", "+CONTINUE r1\r\n", "r1", "151"},
		{"initial_refused", initial, initial, false, false, "", "-ERR refused\r\n", "?", "-1"},
		{"clear_failed", initial, out, false, false, "delete", "+CONTINUE r1\r\n", "r1", "151"},
		{"rename_failed", local, out, true, false, "set", "+CONTINUE r1\r\n", "r1", "201"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
			require.NoError(t, err)
			defer ln.Close()
			require.NoError(t, ln.SetDeadline(time.Now().Add(3*time.Second)))
			type result struct {
				req [][]string
				err error
			}
			done := make(chan result, 1)
			go func() { req, e := serveSyncMetaTestSource(ln, tc.reply); done <- result{req, e} }()
			cfg := config.RedisConfig{Type: config.RedisTypeStandalone, Addresses: []string{ln.Addr().String()}}
			source, err := redis.NewStandaloneRedis(cfg)
			require.NoError(t, err)
			defer source.Close()
			history := &snapshotHistory{syncMetaTestChannel: syncMetaTestChannel{start: tc.local, valid: tc.valid, runID: tc.local.RunId}, snapshot: tc.snapshot, reject: tc.reject}
			dest := &syncMetaTestOutput{start: tc.out}
			ri := NewRedisInput(cfg)
			defer ri.Stop()
			ri.SetChannel(history)
			ri.SetOutput(dest)
			full, size, from, to, err := ri.syncMeta(context.Background(), source)
			transcript := <-done
			require.NoError(t, transcript.err)
			require.Equal(t, []string{"psync", tc.id, tc.offset}, transcript.req[4])
			if tc.reject != "" || tc.reply[0] == '-' {
				require.Error(t, err)
				require.Empty(t, dest.setRunIDs)
				return
			}
			require.NoError(t, err)
			require.False(t, full)
			require.Equal(t, []string{"r1"}, dest.setRunIDs)
			if tc.snapshot {
				require.EqualValues(t, 12, size)
				require.EqualValues(t, 200, from.Offset)
				require.EqualValues(t, 168, to.Offset)
			} else {
				require.Equal(t, out, from)
				require.Equal(t, out, to)
			}
		})
	}
}
