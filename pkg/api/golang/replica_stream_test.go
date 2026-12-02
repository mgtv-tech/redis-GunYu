package golang

import (
	"context"
	"io"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

type replicaStream struct{ UnimplementedApiServiceServer }

func (replicaStream) Sync(req *SyncRequest, stream ApiService_SyncServer) error {
	id := req.GetNode()
	if id.GetNodeId() != "peer" || id.GetAddress() != "source" || id.GetRunId() != "run" {
		return status.Error(codes.FailedPrecondition, "unknown source identity")
	}
	chunk := []byte{0, 'x', 255}
	for _, r := range []*SyncResponse{
		{Code: SyncResponse_META, Offset: req.GetOffset(), Meta: &SyncResponse_Meta{RunId: id.GetRunId(), Aof: true, Msg: "continue"}},
		{Code: SyncResponse_CONTINUE, Offset: req.GetOffset() + int64(len(chunk)), Size: int64(len(chunk)), Data: chunk},
	} {
		if err := stream.Send(r); err != nil {
			return err
		}
	}
	return nil
}

func TestReplicaStreamTransmitsIdentityOffsetsAndFinalStatus(t *testing.T) {
	ln := bufconn.Listen(65536)
	s := grpc.NewServer()
	RegisterApiServiceServer(s, replicaStream{})
	go s.Serve(ln)
	defer s.Stop()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	conn, err := grpc.DialContext(ctx, "buf", grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return ln.Dial() }), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock())
	require.NoError(t, err)
	defer conn.Close()
	client := NewApiServiceClient(conn)
	for _, id := range []*Node{nil, {NodeId: "peer", Address: "source", RunId: "run"}} {
		st, err := client.Sync(ctx, &SyncRequest{Node: id, Offset: 1 << 38})
		require.NoError(t, err)
		head, err := st.Recv()
		if id == nil {
			require.Equal(t, codes.FailedPrecondition, status.Code(err))
			continue
		}
		require.NoError(t, err)
		require.Equal(t, "META", head.GetCode().String())
		require.EqualValues(t, 1<<38, head.GetOffset())
		require.Equal(t, "run", head.GetMeta().GetRunId())
		require.True(t, head.GetMeta().GetAof())
		require.Equal(t, "continue", head.GetMeta().GetMsg())
		data, err := st.Recv()
		require.NoError(t, err)
		require.Equal(t, SyncResponse_CONTINUE, data.GetCode())
		require.EqualValues(t, 3, data.GetSize())
		require.Equal(t, head.GetOffset()+data.GetSize(), data.GetOffset())
		require.Equal(t, []byte{0, 'x', 255}, data.GetData())
		_, err = st.Recv()
		require.ErrorIs(t, err, io.EOF)
	}
}
