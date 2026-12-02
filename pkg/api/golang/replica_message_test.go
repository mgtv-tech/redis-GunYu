package golang

import (
	"bytes"
	"compress/gzip"
	"io"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
)

func TestReplicaMessageReuseClearsPriorFrame(t *testing.T) {
	frames := []proto.Message{
		&Node{NodeId: "source", Address: "host", RunId: "redis-history"},
		&SyncRequest{Node: &Node{RunId: "redis-history"}, Offset: 154},
		&SyncResponse{Code: SyncResponse_HANDOVER, Offset: 154, Size: 2, Data: []byte{0, 255}, Meta: &SyncResponse_Meta{Aof: true}},
		&SyncResponse_Meta{RunId: "redis-history", Aof: true, Msg: "next"},
	}
	for _, original := range frames {
		t.Run(string(original.ProtoReflect().Descriptor().Name()), func(t *testing.T) {
			buf, err := proto.Marshal(original)
			require.NoError(t, err)
			reused := proto.Clone(original)
			proto.Reset(reused)
			require.True(t, proto.Equal(reused, reused.ProtoReflect().New().Interface()))
			require.NoError(t, proto.Unmarshal(buf, reused))
			require.True(t, proto.Equal(original, reused))
			require.NoError(t, proto.Unmarshal(nil, reused))
			require.Empty(t, reused.ProtoReflect().GetUnknown())
			require.True(t, proto.Equal(reused, reused.ProtoReflect().New().Interface()))
		})
	}
	var req *SyncRequest
	var resp *SyncResponse
	require.Empty(t, req.GetNode().GetRunId())
	require.Empty(t, req.GetNode().GetAddress())
	require.Empty(t, req.GetNode().GetNodeId())
	require.Zero(t, req.GetOffset())
	require.Empty(t, resp.GetData())
	require.Zero(t, resp.GetOffset())
	require.Zero(t, resp.GetSize())
	require.Equal(t, SyncResponse_META, resp.GetCode())
	require.False(t, resp.GetMeta().GetAof())
	require.Empty(t, resp.GetMeta().GetRunId())
	require.Empty(t, resp.GetMeta().GetMsg())
}

func TestLegacyReplicaDescriptorsResolveWireTypes(t *testing.T) {
	frames := []interface{ Descriptor() ([]byte, []int) }{&Node{}, &SyncRequest{}, &SyncResponse{}, &SyncResponse_Meta{}}
	for _, f := range frames {
		raw, path := f.Descriptor()
		zr, err := gzip.NewReader(bytes.NewReader(raw))
		require.NoError(t, err)
		data, err := io.ReadAll(zr)
		require.NoError(t, err)
		require.NoError(t, zr.Close())
		var fd descriptorpb.FileDescriptorProto
		require.NoError(t, proto.Unmarshal(data, &fd))
		msg := fd.MessageType[path[0]]
		for _, part := range path[1:] {
			msg = msg.NestedType[part]
		}
		modern := f.(proto.Message).ProtoReflect().Descriptor()
		require.Equal(t, string(modern.Name()), msg.GetName())
		for _, field := range msg.Field {
			require.Equal(t, field.GetName(), string(modern.Fields().ByNumber(protoreflect.FieldNumber(field.GetNumber())).Name()))
		}
	}
	for n, name := range SyncResponse_Code_name {
		code := SyncResponse_Code(n)
		raw, path := code.EnumDescriptor()
		require.NotEmpty(t, raw)
		require.Equal(t, []int{2, 0}, path)
		require.Equal(t, name, code.Enum().String())
		require.Equal(t, code, code.Type().New(code.Number()).(SyncResponse_Code))
	}
}
