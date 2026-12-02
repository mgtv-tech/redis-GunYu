package syncer

import (
	"context"
	"errors"
	"testing"

	"github.com/mgtv-tech/redis-GunYu/config"
	pb "github.com/mgtv-tech/redis-GunYu/pkg/api/golang"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

type replicaHandshakeTestClient struct {
	requests []*pb.SyncRequest
	stream   pb.ApiService_SyncClient
}

type leaderHandshakeStream struct {
	grpc.ServerStream
	responses []*pb.SyncResponse
}

func (s *leaderHandshakeStream) Send(resp *pb.SyncResponse) error {
	s.responses = append(s.responses, resp)
	return nil
}

func TestReplicaHandshakeDuringLeaderPauseAndResume(t *testing.T) {
	leader := newStateTestSyncer(true)
	defer leader.channel.Close()
	leader.role = SyncerRoleLeader
	follower := NewReplicaFollower(1, leader.cfg.Input.Address(), nil, nil)
	defer follower.Stop()
	req := &pb.SyncRequest{Node: &pb.Node{Address: leader.cfg.Input.Address()}}

	checkRetry := func(state SyncerState) {
		t.Helper()
		stream := &leaderHandshakeStream{}
		require.NoError(t, leader.ServiceReplica(req, stream))
		require.Len(t, stream.responses, 1)
		reply := stream.responses[0]
		require.Equal(t, pb.SyncResponse_ERROR, reply.GetCode())
		err := follower.handleResp(nil, reply)
		require.ErrorContains(t, err, state.String())
		require.NotErrorIs(t, err, ErrBreak)
		require.NotErrorIs(t, err, ErrRole)
		require.Equal(t, state, leader.State())
	}
	checkRetry(SyncerStatePause)
	leader.Resume()
	checkRetry(SyncerStateReadyRun)

	leader.Stop()
	stream := &leaderHandshakeStream{}
	require.ErrorIs(t, leader.ServiceReplica(req, stream), ErrReplicaNoRunning)
	require.Len(t, stream.responses, 1)
	require.ErrorIs(t, follower.handleResp(nil, stream.responses[0]), ErrRestart)
}

func TestReplicaLeaderRetriesHandshakeUntilReady(t *testing.T) {
	input := NewRedisInput(config.RedisConfig{Addresses: []string{"input-A"}})
	ch := NewMemoryChannel(MemoryConf{InputId: "input-A"})
	defer ch.Close()
	leader := NewReplicaLeader(input, ch)
	leader.Start()
	defer leader.Stop()
	req := &pb.SyncRequest{Node: &pb.Node{}}
	exchange := func(code pb.SyncResponse_Code, wantErr error) *pb.SyncResponse {
		t.Helper()
		stream := &leaderHandshakeStream{}
		err := leader.Handle(nil, req, stream)
		require.ErrorIs(t, err, wantErr)
		require.Len(t, stream.responses, 1)
		require.Equal(t, code, stream.responses[0].GetCode())
		return stream.responses[0]
	}
	follower := NewReplicaFollower(1, "input-A", ch, nil)
	defer follower.Stop()
	checkRetry := func() {
		t.Helper()
		resp := exchange(pb.SyncResponse_ERROR, nil)
		err := follower.handleResp(nil, resp)
		require.Error(t, err)
		require.NotErrorIs(t, err, ErrBreak)
		require.NotErrorIs(t, err, ErrRole)
	}
	checkRetry()
	input.setRunIds([]string{"current", "previous"})
	require.NoError(t, ch.SetRunId("previous"))
	checkRetry()
	require.NoError(t, ch.SetRunId("current"))
	meta := exchange(pb.SyncResponse_META, nil)
	require.Equal(t, "current", meta.GetMeta().GetRunId())
	req.Node.RunId, req.Offset = "current", meta.GetOffset()+1
	exchange(pb.SyncResponse_HANDOVER, ErrLeaderHandover)
}

func (c *replicaHandshakeTestClient) Sync(_ context.Context, req *pb.SyncRequest, _ ...grpc.CallOption) (pb.ApiService_SyncClient, error) {
	c.requests = append(c.requests, req)
	return c.stream, nil
}

type replicaHandshakeTestStream struct {
	grpc.ClientStream
	response  *pb.SyncResponse
	err       error
	recvCalls int
}

func (s *replicaHandshakeTestStream) Recv() (*pb.SyncResponse, error) {
	s.recvCalls++
	return s.response, s.err
}

func TestReplicaHandshakeReportsLeaderPosition(t *testing.T) {
	const inputAddress = "input-A"
	errRecv := errors.New("injected Recv error")
	tests := []struct {
		name      string
		response  *pb.SyncResponse
		recvErr   error
		wantErr   bool
		wantErrIs error
	}{
		{
			name: "leader_position",
			response: &pb.SyncResponse{
				Code:   pb.SyncResponse_META,
				Meta:   &pb.SyncResponse_Meta{RunId: "r2"},
				Offset: 200,
			},
		},
		{
			name:     "empty_run_id",
			response: &pb.SyncResponse{Code: pb.SyncResponse_META, Meta: &pb.SyncResponse_Meta{}, Offset: 200},
			wantErr:  true,
		},
		{name: "recv_error", recvErr: errRecv, wantErr: true, wantErrIs: errRecv},
		{
			name:      "handover",
			response:  &pb.SyncResponse{Code: pb.SyncResponse_HANDOVER},
			wantErr:   true,
			wantErrIs: ErrLeaderTakeover,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rf := NewReplicaFollower(1, inputAddress, nil, nil)
			t.Cleanup(rf.Stop)
			stream := &replicaHandshakeTestStream{response: tc.response, err: tc.recvErr}
			cli := &replicaHandshakeTestClient{stream: stream}

			sp, err := rf.protoHandShake(cli)
			if len(cli.requests) != 1 {
				t.Errorf("Sync calls = %d, want 1", len(cli.requests))
			} else if got := cli.requests[0].GetNode().GetAddress(); got != inputAddress {
				t.Errorf("Sync request node address = %q, want %q", got, inputAddress)
			}
			if stream.recvCalls != 1 {
				t.Errorf("Recv calls = %d, want 1", stream.recvCalls)
			}
			if (err != nil) != tc.wantErr {
				t.Errorf("protoHandShake error = %v, want error present = %t", err, tc.wantErr)
			}
			if tc.wantErrIs != nil && !errors.Is(err, tc.wantErrIs) {
				t.Errorf("protoHandShake error = %v, want %v", err, tc.wantErrIs)
			}
			if !tc.wantErr && (sp.RunId != "r2" || sp.Offset != 200) {
				t.Errorf("leader position = (%q, %d), want (r2, 200)", sp.RunId, sp.Offset)
			}
		})
	}
}
