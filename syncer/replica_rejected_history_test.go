package syncer

import (
	"errors"
	"io"
	"testing"

	"github.com/mgtv-tech/redis-GunYu/config"
	pb "github.com/mgtv-tech/redis-GunYu/pkg/api/golang"
	usync "github.com/mgtv-tech/redis-GunYu/pkg/sync"
	"github.com/stretchr/testify/require"
)

type refusedHistory struct {
	failedRecoveryChannel
	offset Offset
}

func (c *refusedHistory) NewReader(o Offset) (ChannelReader, error)                { c.offset = o; return nil, c.err }
func (c *refusedHistory) NewAofWritter(io.Reader, int64) (AofChannelWriter, error) { return nil, c.err }
func (c *refusedHistory) NewRdbWriter(io.Reader, int64, int64) (RdbChannelWriter, error) {
	return nil, c.err
}

func TestFollowerRefusesUnusableHistoryBeforeReceivingFrames(t *testing.T) {
	for _, aof := range []bool{false, true} {
		for _, stage := range []string{"delete", "set", "open"} {
			failure := errors.New("history " + stage)
			ch := &refusedHistory{failedRecoveryChannel: failedRecoveryChannel{syncMetaTestChannel: syncMetaTestChannel{start: StartPoint{RunId: "r", Offset: 80}, runID: "r"}, stage: stage, err: failure}}
			follow := NewReplicaFollower(1, "node", ch, nil)
			resp := &pb.SyncResponse{Offset: 100, Size: 12, Meta: &pb.SyncResponse_Meta{Aof: aof}}
			var err error
			if aof {
				err = follow.aofSync(ch.start, nil, resp)
			} else {
				err = follow.rdbSync(ch.start, nil, resp)
			}
			require.ErrorIs(t, err, failure)
			if stage != "open" {
				require.ErrorIs(t, err, ErrRestart)
			}
			follow.Stop()
		}
	}
	ch := &refusedHistory{}
	f := NewReplicaFollower(1, "node", ch, nil)
	defer f.Stop()
	require.ErrorContains(t, f.rdbSync(StartPoint{}, nil, &pb.SyncResponse{Size: -1}), "invalid RDB size")
	require.NoError(t, f.rdbSync(StartPoint{}, nil, &pb.SyncResponse{Meta: &pb.SyncResponse_Meta{Aof: true}}))
	require.Empty(t, ch.runChanges)
}
func TestLeaderRejectsStaleAndUnreadableRequests(t *testing.T) {
	in := NewRedisInput(config.RedisConfig{Addresses: []string{"source"}})
	defer in.Stop()
	in.setRunIds([]string{"active"})
	ch := &refusedHistory{failedRecoveryChannel: failedRecoveryChannel{syncMetaTestChannel: syncMetaTestChannel{start: StartPoint{RunId: "active", Offset: 505}}, err: io.ErrClosedPipe}}
	l := NewReplicaLeader(in, ch)
	l.Start()
	defer l.Stop()
	wait := usync.NewWaitCloser(nil)
	defer wait.Close(nil)
	for _, tc := range []struct {
		id   string
		code pb.SyncResponse_Code
	}{{"stale", pb.SyncResponse_ERROR}, {"active", pb.SyncResponse_CLEAR}} {
		sink := &leaderHandshakeStream{}
		err := l.Handle(wait, &pb.SyncRequest{Node: &pb.Node{RunId: tc.id}, Offset: 12}, sink)
		require.Error(t, err)
		require.Len(t, sink.responses, 1)
		require.Equal(t, tc.code, sink.responses[0].Code)
		if tc.id == "active" {
			require.Equal(t, Offset{RunId: "active", Offset: 505}, ch.offset)
		}
	}
}
