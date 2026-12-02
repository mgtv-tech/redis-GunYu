package syncer

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	pb "github.com/mgtv-tech/redis-GunYu/pkg/api/golang"
	"github.com/mgtv-tech/redis-GunYu/pkg/cluster"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	usync "github.com/mgtv-tech/redis-GunYu/pkg/sync"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

type replicaRDBTestStream struct {
	grpc.ClientStream
	chunks []string
	endErr error
}

func (s *replicaRDBTestStream) Recv() (*pb.SyncResponse, error) {
	if len(s.chunks) == 0 {
		return nil, s.endErr
	}
	chunk := s.chunks[0]
	s.chunks = s.chunks[1:]
	return &pb.SyncResponse{Code: pb.SyncResponse_CONTINUE, Data: []byte(chunk), Size: int64(len(chunk))}, nil
}

func TestReplicaFollowerRDBTransferBytes(t *testing.T) {
	const (
		runID        = "r1"
		offset int64 = 200
		size   int64 = 5
	)
	tests := []struct {
		name    string
		chunks  []string
		endErr  error
		wantErr error
	}{
		{name: "complete", chunks: []string{"ab", "cde"}, endErr: io.EOF},
		{name: "interrupted", chunks: []string{"ab"}, endErr: io.ErrUnexpectedEOF, wantErr: io.ErrUnexpectedEOF},
		{name: "premature_eof", chunks: []string{"ab"}, endErr: io.EOF, wantErr: io.ErrUnexpectedEOF},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ch := NewMemoryChannel(MemoryConf{InputId: "d5", MaxSize: 1 << 20, LogSize: 64})
			t.Cleanup(func() { _ = ch.Close() })
			follower := NewReplicaFollower(1, "d5", ch, nil)
			t.Cleanup(follower.Stop)
			deadline := time.AfterFunc(5*time.Second, func() { follower.wait.Close(context.DeadlineExceeded) })
			t.Cleanup(func() { deadline.Stop() })

			first := &pb.SyncResponse{
				Code:   pb.SyncResponse_META,
				Meta:   &pb.SyncResponse_Meta{Aof: false},
				Offset: offset,
				Size:   size,
			}
			stream := &replicaRDBTestStream{chunks: tc.chunks, endErr: tc.endErr}
			err := follower.rdbSync(StartPoint{RunId: runID}, stream, first)
			left, rdbSize := ch.GetRdb(runID)
			t.Logf("RDB offset=%d size=%d chunks=%q stream end=%v; rdbSync error=%v, GetRdb=(%d, %d)",
				offset, size, tc.chunks, tc.endErr, err, left, rdbSize)
			if tc.wantErr != nil {
				assert.ErrorIs(t, err, tc.wantErr)
				assert.Equal(t, int64(-1), left, "unpublished RDB offset")
				assert.Equal(t, int64(-1), rdbSize, "unpublished RDB size")
				return
			}

			require.NoError(t, err)
			assert.Equal(t, offset, left)
			assert.Equal(t, size, rdbSize)

			reader, err := ch.NewReader(Offset{RunId: runID, Offset: 0})
			require.NoError(t, err)
			defer reader.Close()
			assert.False(t, reader.IsAof())
			assert.Equal(t, offset, reader.Left())
			assert.Equal(t, size, reader.Size())

			wait := usync.NewWaitCloserFromParent(follower.wait, nil)
			defer wait.Close(nil)
			reader.Start(wait)
			data := make([]byte, size)
			_, err = io.ReadFull(reader.IoReader(), data)
			wait.WgWait()
			require.NoError(t, err)
			require.NoError(t, wait.Error())
			assert.Equal(t, "abcde", string(data))
		})
	}
}

type cancelRDBStream struct {
	grpc.ClientStream
	ctx     context.Context
	reading chan struct{}
	sent    bool
}

func (s *cancelRDBStream) Recv() (*pb.SyncResponse, error) {
	if !s.sent {
		s.sent = true
		return &pb.SyncResponse{Code: pb.SyncResponse_CONTINUE, Data: []byte("ab"), Size: 2}, nil
	}
	close(s.reading)
	<-s.ctx.Done()
	return nil, s.ctx.Err()
}

func TestReplicaRDBFrameSpansReads(t *testing.T) {
	follower := NewReplicaFollower(1, "frame-reads", nil, nil)
	defer follower.Stop()
	stream := &replicaRDBTestStream{chunks: []string{"abcd", "ef"}, endErr: io.ErrUnexpectedEOF}
	r := &replicaRdbReader{follower: follower, stream: stream, remaining: 6}
	buf := make([]byte, 2)
	_, err := io.ReadFull(r, buf)
	require.NoError(t, err)
	require.Equal(t, "ab", string(buf))
	rest, err := io.ReadAll(r)
	require.NoError(t, err)
	require.Equal(t, "cdef", string(rest))
}

func TestReplicaFollowerCancelsPartialRDB(t *testing.T) {
	ch := NewMemoryChannel(MemoryConf{InputId: "cancel-rdb", MaxSize: 1024})
	defer ch.Close()
	follower := NewReplicaFollower(1, "cancel-rdb", ch, nil)
	defer follower.Stop()
	stream := &cancelRDBStream{ctx: follower.wait.Context(), reading: make(chan struct{})}
	done := make(chan error, 1)
	go func() {
		done <- follower.rdbSync(StartPoint{RunId: "r1"}, stream, &pb.SyncResponse{Offset: 200, Size: 5})
	}()
	select {
	case <-stream.reading:
	case <-time.After(3 * time.Second):
		t.Fatal("writer did not start receiving")
	}
	follower.Stop()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(3 * time.Second):
		t.Fatal("cancelled RDB transfer did not stop")
	}
	left, size := ch.GetRdb("r1")
	require.Equal(t, int64(-1), left)
	require.Equal(t, int64(-1), size)
}

const handoffTimeout = 5 * time.Second

type handoffStep struct {
	want            StartPoint
	offset, size    int64
	chunks          []string
	sent, cancelled chan struct{} // open AOF streams only
}

type handoffServer struct {
	pb.UnimplementedApiServiceServer
	t       *testing.T
	steps   []handoffStep
	failure chan error

	mu       sync.Mutex
	requests []StartPoint
}

func (s *handoffServer) Sync(req *pb.SyncRequest, stream pb.ApiService_SyncServer) error {
	got := StartPoint{RunId: req.GetNode().GetRunId(), Offset: req.GetOffset()}
	s.mu.Lock()
	i := len(s.requests)
	s.requests = append(s.requests, got)
	s.mu.Unlock()
	s.t.Logf("request %d node=%q runID=%q offset=%d", i+1, req.GetNode().GetAddress(), got.RunId, got.Offset)
	var err error
	switch {
	case i >= len(s.steps):
		err = fmt.Errorf("unexpected request %d: %v", i+1, req)
	case req.GetNode().GetAddress() != "input-R1" || got != s.steps[i].want:
		err = fmt.Errorf("request %d: got %v, want node=input-R1 position=%+v", i+1, req, s.steps[i].want)
	}
	if err != nil {
		select {
		case s.failure <- err:
		default:
		}
		return err
	}
	step := s.steps[i]
	meta := &pb.SyncResponse_Meta{RunId: "r1", Aof: step.sent != nil}
	if err := stream.Send(&pb.SyncResponse{Code: pb.SyncResponse_META, Offset: step.offset, Size: step.size, Meta: meta}); err != nil {
		return err
	}
	offset := step.offset
	for _, chunk := range step.chunks {
		size := int64(len(chunk))
		offset += size
		frame := &pb.SyncResponse{Code: pb.SyncResponse_CONTINUE, Data: []byte(chunk), Size: size, Offset: offset}
		s.t.Logf("request %d frame offset=%d declared=%d bytes=%d", i+1, frame.Offset, frame.Size, len(frame.Data))
		if err := stream.Send(frame); err != nil {
			return err
		}
	}
	if step.sent != nil {
		close(step.sent)
		<-stream.Context().Done()
		close(step.cancelled)
	}
	return nil
}

func readHandoffBytes(t *testing.T, ch Channel, offset, left int64, aof bool, want string) []byte {
	t.Helper()
	reader, err := ch.NewReader(Offset{RunId: "r1", Offset: offset})
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), handoffTimeout)
	defer cancel()
	wait := usync.NewWaitCloserFromContext(ctx, nil)
	defer func() {
		wait.Close(nil)
		reader.Close()
		done := make(chan struct{})
		go func() { wait.WgWait(); close(done) }()
		select {
		case <-done:
		case <-time.After(handoffTimeout):
			t.Errorf("reader at %d did not stop", offset)
		}
	}()
	require.Equal(t, aof, reader.IsAof())
	require.Equal(t, left, reader.Left())
	reader.Start(wait)
	data := make([]byte, len(want))
	_, err = io.ReadFull(reader.IoReader(), data)
	require.NoError(t, err)
	require.Equal(t, []byte(want), data)
	return data
}

func TestReplicaFollowerRDBThenAOFHandoff(t *testing.T) {
	const (
		first          = "*2\r\n$4\r\nINCR\r\n$1\r\nn\r\n"
		second         = "*3\r\n$5\r\nRPUSH\r\n$3\r\nseq\r\n$1\r\na\r\n"
		third          = "*3\r\n$5\r\nRPUSH\r\n$3\r\nseq\r\n$1\r\nb\r\n"
		firstAOF       = first + second
		base     int64 = 200
		cached         = base + int64(len(firstAOF))
		end            = cached + int64(len(third))
	)
	for _, tc := range []struct {
		name     string
		reattach bool
	}{
		{"ordered_then_cancel", false}, {"reattach_at_cached_offset", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ch := NewMemoryChannel(MemoryConf{InputId: "input-R1", MaxSize: 1 << 20, LogSize: 4096})
			t.Cleanup(func() { require.NoError(t, ch.Close()) })
			aofStep := func(left int64, chunks ...string) handoffStep {
				return handoffStep{want: StartPoint{RunId: "r1", Offset: left}, offset: left, size: -1,
					chunks: chunks, sent: make(chan struct{}), cancelled: make(chan struct{})}
			}
			steps := []handoffStep{
				{offset: base},
				{want: StartPoint{RunId: "r1", Offset: base}, offset: base, size: 5, chunks: []string{"ab", "cde"}},
				aofStep(base, firstAOF[:7], firstAOF[7:]),
			}
			if tc.reattach {
				steps = append(steps, handoffStep{offset: end}, aofStep(cached, third))
			}
			script := &handoffServer{t: t, steps: steps, failure: make(chan error, 1)}
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			server := grpc.NewServer()
			pb.RegisterApiServiceServer(server, script)
			served := make(chan error, 1)
			go func() { served <- server.Serve(listener) }()
			t.Cleanup(func() {
				server.Stop()
				select {
				case err := <-served:
					require.NoError(t, err)
				case <-time.After(handoffTimeout):
					t.Error("gRPC server did not stop")
				}
			})
			leader := &cluster.RoleInfo{Address: listener.Addr().String(), Role: cluster.RoleLeader}
			runRound := func(step handoffStep, wantRight int64, payload string) {
				t.Helper()
				f := NewReplicaFollower(1, "input-R1", ch, leader)
				result := make(chan error, 1)
				go func() { result <- f.Run(); close(result) }()
				defer func() {
					if t.Failed() {
						f.wait.Close(context.Canceled)
						server.Stop()
						select {
						case <-result:
						case <-time.After(handoffTimeout):
							t.Error("follower cleanup timed out")
						}
					}
				}()
				select {
				case <-step.sent:
				case err := <-script.failure:
					t.Fatal(err)
				case err := <-result:
					t.Fatalf("Run returned before AOF transfer: %v", err)
				case <-time.After(handoffTimeout):
					t.Fatal("timed out waiting for AOF frames")
				}
				require.Eventually(t, func() bool {
					sp, err := ch.StartPoint([]string{"r1"})
					return err == nil && sp == (StartPoint{RunId: "r1", Offset: wantRight})
				}, handoffTimeout, time.Millisecond)
				rdbOffset, size := ch.GetRdb("r1")
				left, right := ch.GetOffsetRange("r1")
				t.Logf("GetRdb=(%d,%d) offset range=[%d,%d]", rdbOffset, size, left, right)
				require.Equal(t, []int64{base, 5, base, wantRight}, []int64{rdbOffset, size, left, right})
				readHandoffBytes(t, ch, base-1, base, false, "abcde")
				data := readHandoffBytes(t, ch, base, base, true, payload)
				decoder := client.NewDecoder(bufio.NewReader(bytes.NewReader(data)))
				commands := []struct {
					cmd  string
					args [][]byte
					end  int64
				}{
					{"incr", [][]byte{[]byte("n")}, int64(len(first))},
					{"rpush", [][]byte{[]byte("seq"), []byte("a")}, cached - base},
					{"rpush", [][]byte{[]byte("seq"), []byte("b")}, end - base},
				}
				for _, want := range commands {
					if want.end > int64(len(payload)) {
						break
					}
					resp, offset, err := client.MustDecodeOpt(decoder)
					require.NoError(t, err)
					cmd, args, err := client.ParseArgs(resp)
					require.NoError(t, err)
					require.Equal(t, want.cmd, cmd)
					require.Equal(t, want.args, args)
					require.Equal(t, want.end, offset)
				}
				if wantRight == end {
					readHandoffBytes(t, ch, cached, cached, true, third)
				}
				stopped := make(chan struct{})
				go func() { f.Stop(); close(stopped) }()
				select {
				case <-stopped:
				case <-time.After(handoffTimeout):
					t.Fatal("Stop timed out")
				}
				select {
				case err := <-result:
					require.NoError(t, err)
				case <-time.After(handoffTimeout):
					t.Fatal("Run did not return")
				}
				select {
				case <-step.cancelled:
				case <-time.After(handoffTimeout):
					t.Fatal("AOF stream still active after Stop")
				}
			}
			runRound(steps[2], cached, firstAOF)
			if tc.reattach {
				runRound(steps[4], end, firstAOF+third)
			}
			script.mu.Lock()
			got := append([]StartPoint(nil), script.requests...)
			script.mu.Unlock()
			var want []StartPoint
			for _, step := range steps {
				want = append(want, step.want)
			}
			require.Equal(t, want, got)
		})
	}
}
