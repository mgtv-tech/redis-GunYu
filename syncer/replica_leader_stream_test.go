package syncer

import (
	"bytes"
	"errors"
	"testing"

	"github.com/mgtv-tech/redis-GunYu/config"
	pb "github.com/mgtv-tech/redis-GunYu/pkg/api/golang"
	usync "github.com/mgtv-tech/redis-GunYu/pkg/sync"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

type interruptedReplicaStream struct {
	grpc.ServerStream
	reject pb.SyncResponse_Code
	err    error
	frames []*pb.SyncResponse
}

func (s *interruptedReplicaStream) Send(f *pb.SyncResponse) error {
	if s.err != nil && s.reject == f.GetCode() {
		return s.err
	}
	s.frames = append(s.frames, f)
	return nil
}

func TestReplicaLeaderServesSameSnapshotAfterDisconnect(t *testing.T) {
	const run = "source-run"
	src := NewRedisInput(config.RedisConfig{Addresses: []string{"source"}})
	src.setRunIds([]string{run})
	ch := NewMemoryChannel(MemoryConf{InputId: "source", MaxSize: 1 << 20, LogSize: 256})
	defer ch.Close()
	require.NoError(t, ch.SetRunId(run))
	payload := bytes.Repeat([]byte("snapshot-byte-"), 450)
	writeClosedRdb(t, ch, 9000, payload)
	wait := usync.NewWaitCloser(nil)
	defer wait.Close(nil)
	leader := NewReplicaLeader(src, ch)
	request := &pb.SyncRequest{Node: &pb.Node{RunId: run}, Offset: 9000 - int64(len(payload))}
	require.ErrorContains(t, leader.Handle(wait, request, &interruptedReplicaStream{}), "not running")
	leader.Start()
	defer leader.Stop()
	disconnected := errors.New("follower disconnected")
	for _, failAt := range []pb.SyncResponse_Code{pb.SyncResponse_META, pb.SyncResponse_CONTINUE} {
		stream := &interruptedReplicaStream{reject: failAt, err: disconnected}
		require.ErrorIs(t, leader.Handle(wait, request, stream), disconnected)
		require.NotEmpty(t, stream.frames)
		require.Equal(t, pb.SyncResponse_FAULT, stream.frames[len(stream.frames)-1].GetCode())
		require.False(t, wait.IsClosed())
	}
	reconnected := &interruptedReplicaStream{}
	require.NoError(t, leader.Handle(wait, request, reconnected))
	require.Greater(t, len(reconnected.frames), 2)
	meta := reconnected.frames[0]
	require.Equal(t, pb.SyncResponse_META, meta.GetCode())
	require.False(t, meta.GetMeta().GetAof())
	require.EqualValues(t, len(payload), meta.GetSize())
	var received []byte
	for _, frame := range reconnected.frames[1:] {
		require.Equal(t, pb.SyncResponse_CONTINUE, frame.GetCode())
		require.EqualValues(t, len(frame.GetData()), frame.GetSize())
		received = append(received, frame.GetData()...)
		require.Equal(t, request.Offset+int64(len(received)), frame.GetOffset())
	}
	require.Equal(t, payload, received)
}

func TestFollowerReconcilesGapBeforeServingNewLeader(t *testing.T) {
	const id = "new-run"
	for _, tc := range []struct {
		name    string
		local   StartPoint
		remote  int64
		want    int64
		changes []string
	}{
		{"initial", StartPoint{RunId: "?", Offset: -1}, 55, 55, []string{"set " + id}},
		{"small_gap", StartPoint{RunId: id, Offset: 50}, 55, 50, []string{"set " + id}},
		{"large_gap", StartPoint{RunId: id, Offset: 50}, 11 << 20, 11 << 20, []string{"delete " + id, "set " + id}},
		{"ahead", StartPoint{RunId: id, Offset: 60}, 55, 60, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ch := &syncMetaTestChannel{start: tc.local}
			f := NewReplicaFollower(0, "source", ch, nil)
			defer f.Stop()
			position, err := f.preSync(StartPoint{RunId: id, Offset: tc.remote})
			require.NoError(t, err)
			require.Equal(t, StartPoint{RunId: id, Offset: tc.want}, position)
			require.Equal(t, tc.changes, ch.runChanges)
		})
	}
}

func TestFollowerClassifiesLeaderRepliesAndClearsOnlyNamedRun(t *testing.T) {
	ch := &syncMetaTestChannel{runID: "before"}
	f := NewReplicaFollower(0, "source", ch, nil)
	defer f.Stop()
	for _, tc := range []struct {
		code  pb.SyncResponse_Code
		scope error
	}{
		{pb.SyncResponse_FAILURE, ErrRestart}, {pb.SyncResponse_FAULT, nil}, {pb.SyncResponse_ERROR, nil}, {pb.SyncResponse_HANDOVER, ErrLeaderTakeover},
	} {
		resp := &pb.SyncResponse{Code: tc.code, Offset: 88, Meta: &pb.SyncResponse_Meta{Msg: "injected reason"}}
		err := f.handleResp(nil, resp)
		require.Error(t, err)
		if tc.scope != nil {
			require.ErrorIs(t, err, tc.scope)
		} else {
			require.NotErrorIs(t, err, ErrBreak)
			require.NotErrorIs(t, err, ErrRole)
		}
		if tc.code != pb.SyncResponse_HANDOVER {
			require.ErrorContains(t, err, "injected reason")
		}
	}
	require.Empty(t, ch.runChanges)
	err := f.handleResp(nil, &pb.SyncResponse{Code: pb.SyncResponse_CLEAR, Meta: &pb.SyncResponse_Meta{Msg: "start point lost"}}, "before")
	require.ErrorContains(t, err, "start point lost")
	require.Equal(t, []string{"delete before"}, ch.runChanges)
}

type failedRecoveryChannel struct {
	syncMetaTestChannel
	stage string
	err   error
}

func (c *failedRecoveryChannel) StartPoint(ids []string) (StartPoint, error) {
	if c.stage == "read" {
		return StartPoint{}, c.err
	}
	return c.syncMetaTestChannel.StartPoint(ids)
}
func (c *failedRecoveryChannel) SetRunId(id string) error {
	if c.stage == "set" {
		return c.err
	}
	return c.syncMetaTestChannel.SetRunId(id)
}
func (c *failedRecoveryChannel) DelRunId(id string) error {
	if c.stage == "delete" {
		return c.err
	}
	return c.syncMetaTestChannel.DelRunId(id)
}

func TestFollowerRecoveryFailuresPublishRestartCause(t *testing.T) {
	failure := errors.New("storage unavailable")
	for _, tc := range []struct {
		name  string
		start StartPoint
		stage string
	}{
		{"read", StartPoint{}, "read"}, {"bind_initial", StartPoint{RunId: "?", Offset: -1}, "set"},
		{"clear_gap", StartPoint{RunId: "r", Offset: 100}, "delete"}, {"bind_after_gap", StartPoint{RunId: "r", Offset: 100}, "set"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ch := &failedRecoveryChannel{syncMetaTestChannel: syncMetaTestChannel{start: tc.start}, stage: tc.stage, err: failure}
			f := NewReplicaFollower(0, "source", ch, nil)
			defer f.Stop()
			_, err := f.preSync(StartPoint{RunId: "r", Offset: 11 << 20})
			require.ErrorIs(t, err, ErrRestart)
			require.ErrorContains(t, err, failure.Error())
			if tc.name == "bind_after_gap" {
				require.Equal(t, []string{"delete r"}, ch.runChanges)
			} else {
				require.Empty(t, ch.runChanges)
			}
		})
	}
	ch := &failedRecoveryChannel{stage: "read", err: failure}
	src := NewRedisInput(config.RedisConfig{Addresses: []string{"source"}})
	leader := NewReplicaLeader(src, ch)
	leader.Start()
	defer leader.Stop()
	st := &leaderHandshakeStream{}
	require.ErrorIs(t, leader.Handle(nil, &pb.SyncRequest{}, st), failure)
	require.Len(t, st.responses, 1)
	require.Equal(t, pb.SyncResponse_FAULT, st.responses[0].Code)
	require.Equal(t, "read leader start point", st.responses[0].GetMeta().GetMsg())
}
