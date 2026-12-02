package syncer

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/mgtv-tech/redis-GunYu/config"
	pb "github.com/mgtv-tech/redis-GunYu/pkg/api/golang"
	"github.com/mgtv-tech/redis-GunYu/pkg/cluster"
	"github.com/mgtv-tech/redis-GunYu/pkg/io/pipe"
	"github.com/mgtv-tech/redis-GunYu/pkg/log"
	"github.com/mgtv-tech/redis-GunYu/pkg/metric"
	usync "github.com/mgtv-tech/redis-GunYu/pkg/sync"
)

var (
	leaderSendData = metric.NewCounterVec(metric.CounterVecOpts{
		Namespace: config.AppName,
		Subsystem: "replica_leader",
		Name:      "send",
		Labels:    []string{"input"},
	})
	followerRecvData = metric.NewCounterVec(metric.CounterVecOpts{
		Namespace: config.AppName,
		Subsystem: "replica_follower",
		Name:      "recv",
		Labels:    []string{"input"},
	})
	followerOffsetGauge = metric.NewGaugeVec(metric.GaugeVecOpts{
		Namespace: config.AppName,
		Subsystem: "replica_follower",
		Name:      "recv_offset",
		Labels:    []string{"input"},
	})
)

type ReplicaLeader struct {
	start   atomic.Bool
	logger  log.Logger
	input   Input
	channel Channel
}

func NewReplicaLeader(input Input, channel Channel) *ReplicaLeader {
	replica := &ReplicaLeader{
		logger:  log.WithLogger(config.LogModuleName(fmt.Sprintf("[ReplicaLeader(%s)] ", input.Id()))),
		input:   input,
		channel: channel,
	}
	return replica
}

func (rl *ReplicaLeader) Start() {
	rl.start.Store(true)
}

func (rl *ReplicaLeader) Stop() {
	rl.start.Store(false)
}

func (rl *ReplicaLeader) handleError(stream pb.ApiService_SyncServer, err error, code pb.SyncResponse_Code, msg string, runId string) error {
	if err != nil {
		if code >= pb.SyncResponse_ERROR {
			rl.logger.Errorf("%s", err.Error())
		} else {
			rl.logger.Warnf("%s", err.Error())
		}
	}
	stream.Send(&pb.SyncResponse{
		Code: code, Meta: &pb.SyncResponse_Meta{Msg: msg, RunId: runId},
	})
	return err
}

func (rl *ReplicaLeader) Handle(wait usync.WaitCloser, req *pb.SyncRequest, stream pb.ApiService_SyncServer) error {
	if !rl.start.Load() {
		return fmt.Errorf("replica is not running")
	}

	inputRunIds := rl.input.RunIds()
	sp, err := rl.channel.StartPoint(nil)
	if err != nil {
		return rl.handleError(stream, err, pb.SyncResponse_FAULT, "read leader start point", "")
	}
	// A follower can connect after election but before PSYNC has bound the
	// channel to the current input. FAILURE restarts all syncers and gives up
	// leadership. End just this RPC so the follower retries its handshake.
	if len(inputRunIds) == 0 || sp.RunId == "" || sp.RunId == "?" || inputRunIds[0] != sp.RunId {
		return stream.Send(&pb.SyncResponse{
			Code: pb.SyncResponse_ERROR,
			Meta: &pb.SyncResponse_Meta{Msg: "leader replication ID is not ready"},
		})
	}

	followerRunId := req.GetNode().GetRunId()
	followerOffset := req.GetOffset()
	if followerRunId == "" || followerRunId == "?" {
		err := stream.Send(&pb.SyncResponse{
			Code: pb.SyncResponse_META, Meta: &pb.SyncResponse_Meta{RunId: sp.RunId},
			Offset: sp.Offset,
		})
		if err != nil {
			err = fmt.Errorf("server handshake : startPoint(%v), error(%v)", sp, err)
			rl.logger.Errorf("%v", err)
			return rl.handleError(stream, err, pb.SyncResponse_FAULT, "internal error", "")
		} else {
			rl.logger.Infof("server handshake : startPoint(%v), follower(%s:%d)", sp, followerRunId, followerOffset)
		}
		return nil
	}

	if inputRunIds[0] != followerRunId {
		// @TODO a corner case : replica get a newer run id, master is stale
		err := fmt.Errorf("run id is stale : input_run_ids(%v), replica_run_id(%s)", inputRunIds, followerRunId)
		rl.logger.Errorf("%v", err)
		return rl.handleError(stream, err, pb.SyncResponse_ERROR, "internal error", "")
	}

	// if follower's offset is newer, try to hand over the leadership
	if followerOffset-sp.Offset > 0 { // if offset is negative, still workable
		rl.logger.Infof("follower's offset is newer, hand over leadership : follower(%d), leader(%d)", followerOffset, sp.Offset)
		err := stream.Send(&pb.SyncResponse{
			Code:   pb.SyncResponse_HANDOVER,
			Meta:   &pb.SyncResponse_Meta{RunId: sp.RunId},
			Offset: sp.Offset,
		})
		if err != nil {
			rl.logger.Errorf("%v", err)
			return err
		}
		return ErrLeaderHandover
	}

	return rl.sendData(wait, req, stream, StartPoint{RunId: followerRunId, Offset: followerOffset}, sp)
}

func (rl *ReplicaLeader) sendData(wait usync.WaitCloser, req *pb.SyncRequest, stream pb.ApiService_SyncServer, reqSp StartPoint, channelSp StartPoint) error {

	// the offset of follower is invalid
	if !rl.channel.IsValidOffset(Offset{RunId: reqSp.RunId, Offset: reqSp.Offset}) {
		reqSp.Offset = channelSp.Offset
	}

	// pump data from storer
	reader, err := rl.channel.NewReader(Offset{
		RunId:  reqSp.RunId,
		Offset: reqSp.Offset,
	})
	if err != nil {
		err = errors.Join(fmt.Errorf("channel.NewReader error : offset(%s:%d), error(%w)", reqSp.RunId, reqSp.Offset, err))
		return rl.handleError(stream, err, pb.SyncResponse_CLEAR, "internal error", "")
	}

	wait2 := usync.NewWaitCloserFromParent(wait, nil)
	defer wait2.Close(nil)

	reader.Start(wait2)
	ioReader := reader.IoReader()
	offset := reqSp.Offset

	// 2.1 meta sync
	if err := stream.Send(&pb.SyncResponse{
		Code:   pb.SyncResponse_META,
		Meta:   &pb.SyncResponse_Meta{Aof: reader.IsAof()},
		Offset: reader.Left(), Size: reader.Size(),
	}); err != nil {
		rl.logger.Errorf("%v", err)
		return rl.handleError(stream, err, pb.SyncResponse_FAULT, err.Error(), "")
	}

	rl.logger.Infof("start to send data to follower : offset(%d), size(%d)", offset, reader.Size())

	// 2.2 send data
	sendSize := uint64(reader.Size()) // -1 mean max
	if sendSize == 0 {
		sendSize = math.MaxInt64
	}

	inputId := rl.input.Id()
	for !wait2.IsClosed() && sendSize > 0 {
		// @TODO @OPTIMIZE reuse, array of []byte, notice that stream.Send is async
		buf := make([]byte, 1024*4)
		n, err := ioReader.Read(buf)
		if err != nil {
			if errors.Is(err, io.EOF) && n > 0 {
				buf = buf[:n]
				return stream.Send(&pb.SyncResponse{
					Code: pb.SyncResponse_CONTINUE, Offset: offset + int64(n), Size: int64(n),
					Data: buf,
				})
			}
			rl.logger.Errorf("%v", err)
			return rl.handleError(stream, err, pb.SyncResponse_FAULT, "reader error", "")
		}

		buf = buf[:n]
		if err = stream.Send(&pb.SyncResponse{
			Code: pb.SyncResponse_CONTINUE, Offset: offset + int64(n), Size: int64(n),
			Data: buf,
		}); err != nil {
			rl.logger.Errorf("%v", err)
			return rl.handleError(stream, err, pb.SyncResponse_FAULT, "reader error", "")
		}
		offset += int64(n)
		sendSize -= uint64(n)
		leaderSendData.Add(float64(n), inputId)
	}

	return nil
}

// follower

type ReplicaFollower struct {
	wait         usync.WaitCloser
	logger       log.Logger
	inputAddress string
	channel      Channel
	leader       *cluster.RoleInfo
	mux          sync.RWMutex
	conn         *grpc.ClientConn
}

func NewReplicaFollower(id int, inputAddress string, channel Channel, leader *cluster.RoleInfo) *ReplicaFollower {
	replica := &ReplicaFollower{
		logger:       log.WithLogger(config.LogModuleName(fmt.Sprintf("[ReplicaFollower(%s)] ", inputAddress))),
		wait:         usync.NewWaitCloser(nil),
		channel:      channel,
		leader:       leader,
		inputAddress: inputAddress,
	}
	return replica
}

func (rf *ReplicaFollower) Run() error {
	conn, err := rf.newGrpcConn(rf.leader)
	if err != nil {
		return err
	}
	defer conn.Close()

	rf.mux.Lock()
	rf.conn = conn
	rf.mux.Unlock()

	cli := pb.NewApiServiceClient(conn)

	state := 1
	var leaderSp, followerSp StartPoint
	rf.wait.WgAdd(1)
	defer rf.wait.WgDone()

	for !rf.wait.IsClosed() {
		switch state {
		case 1: // shake
			leaderSp, err = rf.protoHandShake(cli)
		case 2: // prepare
			followerSp, err = rf.preSync(leaderSp)
		case 3: // transfer from the negotiated position
			var receivedRdb bool
			receivedRdb, err = rf.syncData(followerSp, cli)
			if err == nil && receivedRdb {
				followerSp, err = rf.channel.StartPoint([]string{leaderSp.RunId})
				if err != nil {
					return errors.Join(ErrRestart, fmt.Errorf("channel.StartPoint error : runId(%s), error(%w)", leaderSp.RunId, err))
				}
				continue // request AOF after the complete RDB
			}
		default:
			state = 1
			rf.wait.Sleep(3 * time.Second) // sleep and try again
		}
		if err == nil {
			state++
		} else {
			state = 1 // restart sync
			rf.logger.Errorf("RunFollower error : state(%d), error(%v)", state, err)
			if errors.Is(err, ErrBreak) || errors.Is(err, ErrRole) {
				rf.wait.Sleep(2 * time.Second)
				return err
			}
			rf.wait.Sleep(3 * time.Second) // sleep and try again
		}
	}

	return nil
}

func (rf *ReplicaFollower) Stop() {
	rf.wait.Close(nil)
	rf.mux.RLock()
	conn := rf.conn
	rf.mux.RUnlock()
	if conn != nil {
		conn.Close()
	}

	rf.wait.WgWait()
}

func (rf *ReplicaFollower) handleResp(err error, resp *pb.SyncResponse, args ...interface{}) error {
	if err != nil {
		return err
	}
	if resp != nil {
		if resp.GetCode() == pb.SyncResponse_FAILURE { // propagation
			err = errors.Join(ErrRestart, fmt.Errorf("code is failure : %s", resp.GetMeta().GetMsg()))
		} else if resp.GetCode() == pb.SyncResponse_ERROR {
			err = fmt.Errorf("code is error : %s", resp.GetMeta().GetMsg())
		} else if resp.GetCode() == pb.SyncResponse_FAULT {
			err = fmt.Errorf("code is fault : %s", resp.GetMeta().GetMsg())
		} else if resp.GetCode() == pb.SyncResponse_HANDOVER {
			err = fmt.Errorf("takeover leadership : %w, leader(%d)", ErrLeaderTakeover, resp.GetOffset())
		} else if resp.GetCode() == pb.SyncResponse_CLEAR {
			if len(args) == 1 {
				runId := args[0].(string)
				rf.channel.DelRunId(runId)
				err = fmt.Errorf("code is error : %s", resp.GetMeta().GetMsg())
			}
			rf.wait.Sleep(1 * time.Second)
		}
	}
	return err
}

func (rf *ReplicaFollower) protoHandShake(cli pb.ApiServiceClient) (sp StartPoint, err error) {
	// 1. get run id and offset
	var stream pb.ApiService_SyncClient
	stream, err = cli.Sync(rf.wait.Context(), &pb.SyncRequest{
		Node: &pb.Node{
			Address: rf.inputAddress,
		},
	})
	if err = rf.handleResp(err, nil); err != nil {
		return
	}
	var resp *pb.SyncResponse
	resp, err = stream.Recv()
	if err = rf.handleResp(err, resp); err != nil {
		return
	}
	sp.RunId = resp.GetMeta().GetRunId()
	if sp.RunId == "" {
		err = rf.handleResp(errors.New("empty run id"), nil)
		return
	}
	sp.Offset = resp.GetOffset()
	return
}

func (rf *ReplicaFollower) preSync(leaderSp StartPoint) (sp StartPoint, err error) {
	sp, err = rf.channel.StartPoint([]string{leaderSp.RunId})
	if err != nil {
		err = errors.Join(ErrRestart, fmt.Errorf("channel.StartPoint error : runId(%s), error(%v)", leaderSp.RunId, err))
		return
	}
	rf.logger.Infof("gap : leader(%v), follower(%v)", leaderSp, sp)

	if sp.IsInitial() || !sp.IsValid() || sp.RunId != leaderSp.RunId {
		if err = rf.channel.SetRunId(leaderSp.RunId); err != nil {
			err = errors.Join(ErrRestart, err)
			return
		}
		sp.RunId = leaderSp.RunId
		sp.Offset = leaderSp.Offset
		return
	}

	// check gap
	gap := leaderSp.Offset - sp.Offset
	if gap > 0 {
		if gap > 10*1024*1024 { // @TODO gap < 0, truncate extra data
			if err = rf.channel.DelRunId(sp.RunId); err != nil {
				err = errors.Join(ErrRestart, err)
				return
			}
			sp.Offset = leaderSp.Offset
		}
		if err = rf.channel.SetRunId(leaderSp.RunId); err != nil {
			err = errors.Join(ErrRestart, err)
			return
		}
	}
	return
}

func (rf *ReplicaFollower) syncData(sp StartPoint, cli pb.ApiServiceClient) (receivedRdb bool, err error) {
	// Release this stream also when the local writer fails before the leader finishes sending.
	ctx, cancel := context.WithCancel(rf.wait.Context())
	defer cancel()
	stream, err := cli.Sync(ctx, &pb.SyncRequest{
		Node:   &pb.Node{RunId: sp.RunId, Address: rf.inputAddress},
		Offset: sp.Offset,
	})
	if err = rf.handleResp(err, nil, sp.RunId); err != nil {
		return false, err
	}
	resp, err := stream.Recv()
	if err = rf.handleResp(err, resp); err != nil {
		return false, err
	}
	if resp.GetMeta().GetAof() {
		return false, rf.aofSync(sp, stream, resp)
	}
	return true, rf.rdbSync(sp, stream, resp)
}

func (rf *ReplicaFollower) rdbSync(followerSp StartPoint, stream pb.ApiService_SyncClient, resp *pb.SyncResponse) error {
	isAof := resp.GetMeta().GetAof()
	if isAof {
		return nil
	}
	rdbSize := resp.GetSize()
	if rdbSize < 0 {
		return fmt.Errorf("invalid RDB size %d", rdbSize)
	}
	left := resp.GetOffset()
	if err := rf.channel.DelRunId(followerSp.RunId); err != nil {
		return errors.Join(ErrRestart, err)
	}
	followerSp.Offset = left
	if err := rf.channel.SetRunId(followerSp.RunId); err != nil {
		return errors.Join(ErrRestart, err)
	}

	rf.logger.Infof("start to sync rdb from leader : offset(%d), size(%d)", resp.GetOffset(), resp.GetSize())
	// Let the channel writer read the stream itself. A separate receive loop
	// used to cancel Wait on short input, then Close marked the partial RDB
	// successful before the writer ever saw the transport error.
	reader := &replicaRdbReader{follower: rf, stream: stream, remaining: rdbSize, offset: left}
	writer, err := rf.channel.NewRdbWriter(reader, left, rdbSize)
	if err != nil {
		return err
	}
	writer.Start()
	err = writer.Wait(rf.wait.Context())
	closeErr := writer.Close()
	if ctxErr := rf.wait.Context().Err(); ctxErr != nil {
		// A concurrent Close may already own finalization. Wait for its
		// cleanup before exposing this channel to the next recovery attempt.
		return errors.Join(err, closeErr, ctxErr, writer.Wait(context.Background()))
	}
	return errors.Join(err, closeErr)
}

// replicaRdbReader adapts replication frames to the byte stream consumed by
// both RDB writers. A frame may span several reads from the writer.
type replicaRdbReader struct {
	follower  *ReplicaFollower
	stream    pb.ApiService_SyncClient
	remaining int64
	offset    int64
	pending   []byte
}

func (r *replicaRdbReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	for len(r.pending) == 0 {
		if r.remaining == 0 {
			return 0, io.EOF
		}
		resp, err := r.stream.Recv()
		if err = r.follower.handleResp(err, resp); err != nil {
			if errors.Is(err, io.EOF) {
				return 0, io.ErrUnexpectedEOF
			}
			return 0, err
		}
		size := resp.GetSize()
		if size < 0 || size > int64(len(resp.GetData())) || size > r.remaining {
			return 0, fmt.Errorf("invalid RDB frame size %d (payload %d, remaining %d)", size, len(resp.GetData()), r.remaining)
		}
		r.pending = resp.GetData()[:size]
		r.remaining -= size
		r.offset += size
		followerRecvData.Add(float64(size), r.follower.inputAddress)
		followerOffsetGauge.Set(float64(r.offset), r.follower.inputAddress)
	}
	n := copy(p, r.pending)
	r.pending = r.pending[n:]
	return n, nil
}

func (rf *ReplicaFollower) aofSync(followerSp StartPoint, stream pb.ApiService_SyncClient, resp *pb.SyncResponse) error {
	sp, err := rf.channel.StartPoint([]string{followerSp.RunId})
	if err != nil {
		return errors.Join(ErrRestart, fmt.Errorf("channel.StartPoint error : startPoint(%v), error(%v)", followerSp, err))
	}

	left := resp.GetOffset()
	if left > sp.Offset && !sp.IsInitial() {
		if err = rf.channel.DelRunId(followerSp.RunId); err != nil {
			return errors.Join(ErrRestart, err)
		}
		sp.Offset = left
		if err = rf.channel.SetRunId(followerSp.RunId); err != nil {
			return errors.Join(ErrRestart, err)
		}
	}

	rf.logger.Infof("start to sync aof from leader : offset(%d)", resp.GetOffset())

	aofWait := usync.NewWaitCloserFromParent(rf.wait, nil)
	piper, pipew := pipe.NewSize(512 * 1024)
	reader := bufio.NewReaderSize(piper, 1024*64)
	writer, err := rf.channel.NewAofWritter(reader, resp.GetOffset())
	if err != nil {
		return err
	}

	syncOffset := resp.GetOffset()
	aofSize := uint64(resp.GetSize())
	aofWait.WgAdd(1)
	usync.SafeGo(func() { // sync from leader
		defer aofWait.WgDone()
		for !aofWait.IsClosed() && aofSize > 0 {
			resp, err = stream.Recv()
			if err = rf.handleResp(err, resp); err != nil {
				if errors.Is(err, io.EOF) && aofSize == 0 {
					return
				}
				aofWait.Close(err)
				return
			}
			chunk := resp.GetData()
			size := resp.GetSize()
			if size > 0 {
				_, err = pipew.Write(chunk[:size])
				if err != nil {
					aofWait.Close(err)
					return
				}
				aofSize -= uint64(size)
				followerRecvData.Add(float64(size), rf.inputAddress)
				syncOffset += size
				followerOffsetGauge.Set(float64(syncOffset), rf.inputAddress)
			}
		}
	}, func(i interface{}) { aofWait.Close(fmt.Errorf("panic: %v", i)) })

	// aof writer
	writer.Start()
	aofWait.Close(writer.Wait(aofWait.Context()))
	writer.Close()
	aofWait.WgWait()
	piper.Close()
	return errors.Join(writer.Close(), aofWait.Error())
}

func (rf *ReplicaFollower) newGrpcConn(leader *cluster.RoleInfo) (*grpc.ClientConn, error) {

	var grpcOpts = []grpc.DialOption{
		grpc.WithChainUnaryInterceptor(ClientUnaryCallInterceptor(grpc.WaitForReady(true))),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
	}
	ctx, cancel := context.WithTimeout(rf.wait.Context(), time.Duration(10*time.Second))
	defer cancel()

	conn, err := grpc.DialContext(ctx, leader.Address, grpcOpts...)
	if err != nil {
		rf.logger.Errorf("dial error : server(%s), error(%v)", leader.Address, err)
		return nil, err
	}
	return conn, nil
}
