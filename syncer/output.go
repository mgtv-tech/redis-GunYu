package syncer

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mgtv-tech/redis-GunYu/config"
	pkgCommon "github.com/mgtv-tech/redis-GunYu/pkg/common"
	"github.com/mgtv-tech/redis-GunYu/pkg/filter"
	"github.com/mgtv-tech/redis-GunYu/pkg/log"
	"github.com/mgtv-tech/redis-GunYu/pkg/metric"
	"github.com/mgtv-tech/redis-GunYu/pkg/rdb"
	"github.com/mgtv-tech/redis-GunYu/pkg/rdbrestore"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/checkpoint"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	usync "github.com/mgtv-tech/redis-GunYu/pkg/sync"
	"github.com/mgtv-tech/redis-GunYu/pkg/util"
)

type Output interface {
	StartPoint(ctx context.Context, runIds []string) (StartPoint, error)
	Send(ctx context.Context, reader ChannelReader) error
	SetRunId(ctx context.Context, runId string) error
	Close()
}

type RedisOutput struct {
	cfg                RedisOutputConfig
	startDbId          int
	logger             log.Logger
	filterCounterRt    atomic.Int64
	sendCounterRt      atomic.Int64
	rdbFilterCounterRt atomic.Int64
	rdbSendCounterRt   atomic.Int64

	cpGuard          sync.RWMutex
	checkpointInMem  checkpoint.CheckpointInfo
	rdbMarkerSeq     atomic.Int64 // RDB markers never advance the committed AOF sequence.
	bisyncSeq        atomic.Int64
	bisyncOffset     atomic.Int64
	bisyncGeneration atomic.Int64
	bisyncLater      map[int64]*checkpoint.BisyncCommitRecord // immutable during AOF replay
	bisyncLastBySlot map[uint16]int64

	outFilter *filter.RedisKeyFilter

	newRedisConn          func(context.Context) (client.Redis, error)
	newRedisConnToAddress func(context.Context, string) (client.Redis, error)
}

var (
	rdbKeySendCounter = metric.NewCounterVec(metric.CounterVecOpts{
		Namespace: config.AppName,
		Subsystem: "output",
		Name:      "rdb_key_send",
		Labels:    []string{"input"},
	})
	rdbKeyFilterCounter = metric.NewCounterVec(metric.CounterVecOpts{
		Namespace: config.AppName,
		Subsystem: "output",
		Name:      "rdb_key_filter",
		Labels:    []string{"input"},
	})

	aofCmdCounter = metric.NewCounterVec(metric.CounterVecOpts{
		Namespace: config.AppName,
		Subsystem: "output",
		Name:      "received_cmd",
		Labels:    []string{"input"},
	})
	sendCounter = metric.NewCounterVec(metric.CounterVecOpts{
		Namespace: config.AppName,
		Subsystem: "output",
		Name:      "send_cmd",
		Labels:    []string{"input"},
	})
	filterCounter = metric.NewCounterVec(metric.CounterVecOpts{
		Namespace: config.AppName,
		Subsystem: "output",
		Name:      "filter_cmd",
		Labels:    []string{"input"},
	})
	sendSizeCounter = metric.NewCounterVec(metric.CounterVecOpts{
		Namespace: config.AppName,
		Subsystem: "output",
		Name:      "send_size",
		Labels:    []string{"input"},
	})
	failCounter = metric.NewCounterVec(metric.CounterVecOpts{
		Namespace: config.AppName,
		Subsystem: "output",
		Name:      "fail_cmd",
		Labels:    []string{"input"},
	})
	succCounter = metric.NewCounterVec(metric.CounterVecOpts{
		Namespace: config.AppName,
		Subsystem: "output",
		Name:      "success_cmd",
		Labels:    []string{"input"},
	})
	batchSendCounter = metric.NewCounterVec(metric.CounterVecOpts{
		Namespace: config.AppName,
		Subsystem: "output",
		Name:      "sender",
		Labels:    []string{"input", "transaction", "result"},
	})
	fullSyncProgress = metric.NewGaugeVec(metric.GaugeVecOpts{
		Namespace: config.AppName,
		Subsystem: "output",
		Name:      "full_sync",
		Labels:    []string{"input"},
	})
	sendOffsetGauge = metric.NewGaugeVec(metric.GaugeVecOpts{
		Namespace: config.AppName,
		Subsystem: "output",
		Name:      "send_offset",
		Labels:    []string{"input"},
	})
	ackOffsetGauge = metric.NewGaugeVec(metric.GaugeVecOpts{
		Namespace: config.AppName,
		Subsystem: "output",
		Name:      "ack_offset",
		Labels:    []string{"input"},
	})
	syncDelayGauge = metric.NewGaugeVec(metric.GaugeVecOpts{
		Namespace: config.AppName,
		Subsystem: "output",
		Name:      "sync_delay",
		Labels:    []string{"input"},
	})
)

func (ro *RedisOutput) Close() {
}

func NewRedisOutput(cfg RedisOutputConfig) *RedisOutput {
	//labels := map[string]string{"id": strconv.Itoa(cfg.Id), "input": cfg.InputName}
	if policy, err := config.NormalizeModuleAuxPolicy(cfg.ModuleAuxPolicy); err == nil {
		cfg.ModuleAuxPolicy = policy
	} else {
		cfg.ModuleAuxPolicy = config.ModuleAuxPolicyFail
	}
	ro := &RedisOutput{
		cfg:    cfg,
		logger: log.WithLogger(config.LogModuleName(fmt.Sprintf("[RedisOutput(%s)] ", cfg.InputName))),
	}
	ro.bisyncOffset.Store(-1)
	if ro.cfg.CanTransaction && ro.cfg.Redis.IsCluster() && !ro.bisyncEnabled() {
		ro.cfg.Redis.GetClusterOptions().HandleMoveErr = false
		ro.cfg.Redis.GetClusterOptions().HandleAskErr = false
	}
	ro.outFilter = &filter.RedisKeyFilter{}
	ro.outFilter.InsertCmdBlackList(filter.NoRouteCmds, true)
	ro.outFilter.InsertCmdBlackList(cfg.Filter.CmdBlacklist, true)

	ro.outFilter.InsertPrefixKeyBlackList([]string{config.CheckpointKey, config.NamespacePrefixKey})
	keyFilter := cfg.Filter.KeyFilter
	if keyFilter != nil {
		ro.outFilter.InsertPrefixKeyBlackList(keyFilter.PrefixKeyBlacklist)
		ro.outFilter.InsertPrefixKeyWhiteList(keyFilter.PrefixKeyWhitelist)
	}

	syncDelayGauge.Set(float64(0), ro.cfg.InputName)

	slotFilter := cfg.Filter.SlotFilter
	if slotFilter != nil {
		ro.outFilter.InsertSlotWhiteList(slotFilter.KeySlotWhitelist)
		ro.outFilter.InsertSlotBlackList(slotFilter.KeySlotBlacklist)
	}
	dbBlackList := cfg.Filter.DbBlacklist
	if len(dbBlackList) > 0 {
		ro.outFilter.InsertDbBlackList(dbBlackList)
	}

	return ro
}

type RedisOutputConfig struct {
	InputName                  string
	CheckpointName             string
	RunId                      string
	BisyncEnabled              bool
	CanTransaction             bool
	Redis                      config.RedisConfig
	EnableResumeFromBreakPoint bool

	ReplaceHashTag         bool               `yaml:"replaceHashTag"`
	KeyExists              string             `yaml:"keyExists"` // replace|ignore|error
	KeyExistsLog           bool               `yaml:"keyExistsLog"`
	FunctionExists         string             `yaml:"functionExists"`
	ModuleAuxPolicy        string             `yaml:"moduleAuxPolicy"`
	MaxProtoBulkLen        int                `yaml:"maxProtoBulkLen"` // proto-max-bulk-len, default value of redis is 512MiB
	TargetDb               int                `yaml:"-"`
	TargetDbMap            map[int]int        `yaml:"targetDbMap"`
	BatchCmdCount          uint               `yaml:"batchCmdCount"`
	BatchTicker            time.Duration      `yaml:"batchTicker"`
	BatchBufferSize        uint64             `yaml:"batchBufferSize"`
	KeepaliveTicker        time.Duration      `yaml:"keepaliveTicker"`
	ReplayRdbParallel      int                `yaml:"replayRdbParallel"`
	Parallelism            int                `yaml:"parallelism"`
	ReplayRdbEnableRestore bool               `yaml:"replayRdbEnableRestore" default:"true"`
	ReplayMode             config.ReplayMode  `yaml:"mode"`
	ReplayPipeline         bool               `yaml:"replayPipeline"`
	UpdateCheckpointTicker time.Duration      `yaml:"updateCheckpointTicker"`
	Stats                  config.OutputStats `yaml:"stats"`

	Filter           config.FilterConfig
	SyncDelayTestKey string
}

func (ro *RedisOutput) rdbParseOptions() []rdb.RdbParseOption {
	opts := []rdb.RdbParseOption{
		rdb.WithTargetRedisVersion(ro.cfg.Redis.Version),
		rdb.WithFunctionExists(ro.cfg.FunctionExists),
	}
	if ro.cfg.ModuleAuxPolicy == config.ModuleAuxPolicyFail {
		opts = append(opts, rdb.WithFailOnModuleAux())
	}
	return opts
}

type cmdExecution struct {
	Cmd           string
	Args          []interface{}
	Offset        int64
	Db            int
	syncDelayNs   int64
	syncDelayHost string
}

func (ro *RedisOutput) SetRunId(ctx context.Context, id string) error {
	oldID := ro.cfg.RunId
	if oldID == id {
		return nil
	}

	err := util.RetryLinearJitter(ctx, func() error {
		cli, err := ro.NewRedisConn(ctx)
		if err != nil {
			return err
		}
		defer cli.Close()
		err = checkpoint.UpdateCheckpoint(cli, ro.cfg.CheckpointName, []string{id, oldID})
		if err != nil {
			ro.logger.Errorf("update checkpoint error : cp(%s), runId(%s,%s), err(%v)", ro.cfg.CheckpointName, id, oldID, err)
		}
		return err
	}, 3, time.Second*4, 0.3)
	if err == nil {
		ro.cfg.RunId = id
		ro.logger.Infof("UpdateCheckpoint : cp(%s), runId(%s,%s)", ro.cfg.CheckpointName, id, oldID)
	}
	return err
}

func (ro *RedisOutput) Send(ctx context.Context, reader ChannelReader) error {
	if reader.IsAof() {
		return ro.SendAof(ctx, reader)
	}
	return ro.SendRdb(ctx, reader)
}

func (ro *RedisOutput) stats(ctx context.Context) {
	if ro.cfg.Stats.DisableLog {
		return
	}
	interval := ro.cfg.Stats.LogInterval
	usync.SafeGo(func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		lFilter := ro.filterCounterRt.Load()
		lSend := ro.sendCounterRt.Load()
		for {
			select {
			case <-ticker.C:
				filter := ro.filterCounterRt.Load()
				send := ro.sendCounterRt.Load()
				ro.logger.Infof("stats : filterCmd(%d), sendCmd(%d)", filter-lFilter, send-lSend)
				lFilter = filter
				lSend = send
			case <-ctx.Done():
				return
			}
		}
	}, nil)
}

func (ro *RedisOutput) SendRdb(ctx context.Context, reader ChannelReader) error {
	err := ro.sendRdb(ctx, reader)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			err = errors.Join(err, ErrRestart) // @TODO handle it
			ro.logger.Infof("send rdb canceled : runId(%s), offset(%d), size(%d)", reader.RunId(), reader.Left(), reader.Size())
		} else {
			ro.logger.Errorf("send rdb done : runId(%s), offset(%d), size(%d), error(%v)", reader.RunId(), reader.Left(), reader.Size(), err)
		}
	} else {
		ro.logger.Debugf("send rdb done : runId(%s), offset(%d), size(%d)", reader.RunId(), reader.Left(), reader.Size())
	}
	return err
}

func (ro *RedisOutput) SendAof(ctx context.Context, reader ChannelReader) error {
	ro.stats(ctx)
	err := ro.sendAof(ctx, reader.RunId(), reader.IoReader(), reader.Left(), reader.Size())
	if err == nil {
		// The sender can observe cancellation before the replay closer records it.
		err = ctx.Err()
	}
	if err != nil {
		if errors.Is(err, context.Canceled) {
			err = errors.Join(err, ErrRestart)
			ro.logger.Infof("send aof done : runId(%s), offset(%d), size(%d)", reader.RunId(), reader.Left(), reader.Size())
		} else {
			ro.logger.Errorf("send aof done : runId(%s), offset(%d), size(%d), error(%v)", reader.RunId(), reader.Left(), reader.Size(), err)
		}
	} else {
		ro.logger.Debugf("send aof done : runId(%s), offset(%d), size(%d)", reader.RunId(), reader.Left(), reader.Size())
	}
	return err
}

func (ro *RedisOutput) sendCounterAdd(v uint) {
	sendCounter.Add(float64(v), ro.cfg.InputName)
	ro.sendCounterRt.Add(int64(v))
}

func (ro *RedisOutput) filterCounterAdd(v uint) {
	filterCounter.Add(float64(v), ro.cfg.InputName)
	ro.filterCounterRt.Add(int64(v))
}

func (ro *RedisOutput) rdbSendCounterAdd(v uint) {
	rdbKeySendCounter.Add(float64(v), ro.cfg.InputName)
	ro.rdbSendCounterRt.Add(int64(v))
}

func (ro *RedisOutput) rdbFilterCounterAdd(v uint) {
	rdbKeyFilterCounter.Add(float64(v), ro.cfg.InputName)
	ro.rdbFilterCounterRt.Add(int64(v))
}

func (ro *RedisOutput) rdbReplay(ctx context.Context, pipe <-chan *rdb.BinEntry) error {
	var ok bool
	cli, err := ro.NewRedisConn(ctx)
	if err != nil {
		ro.logger.Errorf("new redis error : redis(%v), err(%v)", ro.cfg.Redis.Addresses, err)
		return err
	}
	defer cli.Close()

	var ticker = time.Now()
	pingC := 0
	pingFn := func(f bool) {
		if !f {
			pingC++
			return
		}
		if pingC > 0 {
			ticker = time.Now()
			pingC = 0
			return
		}
		if time.Since(ticker) > time.Second*3 {
			ticker = time.Now()
			if _, err := cli.Do("PING"); err != nil {
				ro.logger.Errorf("PING error : %v", err)
			}
		}
	}

	replay := &rdbrestore.RdbReplay{
		Client:          cli,
		RedisVersion:    ro.cfg.Redis.Version,
		EnableRestore:   ro.cfg.ReplayRdbEnableRestore,
		MaxProtoBulkLen: ro.cfg.MaxProtoBulkLen,
		KeyExists:       ro.cfg.KeyExists,
		KeyExistsLog:    ro.cfg.KeyExistsLog,
		ReplaceHashTag:  ro.cfg.ReplaceHashTag,
	}

	currentDB := 0
	var e *rdb.BinEntry
	for {
		select {
		case e, ok = <-pipe:
			if !ok {
				return nil
			}
			if e.Err != nil { // @TODO corrupted data
				return e.Err
			}
			if e.Done {
				return nil
			}
		case <-ctx.Done():
			return ctx.Err()
		}

		filterOut := false
		if ro.outFilter.FilterDb(int(e.DB)) {
			filterOut = true
		} else {
			if tdb, ok := ro.selectDB(currentDB, int(e.DB)); ok {
				currentDB = tdb
				err = redis.SelectDB(cli, uint32(currentDB))
				if err != nil {
					ro.logger.Errorf("select db error : db(%d), err(%v)", currentDB, err)
					return err
				}
			}

			if ro.outFilter.FilterKey(util.BytesToString(e.Key)) ||
				ro.outFilter.FilterSlot(util.BytesToString(e.Key)) {
				filterOut = true
			}
		}

		if filterOut {
			ro.rdbFilterCounterAdd(1)
		} else {
			ro.rdbSendCounterAdd(1)
			err := replay.Replay(e) // @TODO retry
			if err != nil {
				ro.logger.Errorf("restore rdb error : entry(%v), err(%v)", e, err)
				return err
			}
		}
		pingFn(filterOut)
	}
}

func (ro *RedisOutput) sendRdb(pctx context.Context, reader ChannelReader) error {
	ro.logger.Infof("send rdb : runId(%s), offset(%d), size(%d), parallel(%d)", reader.RunId(), reader.Left(), reader.Size(), ro.cfg.ReplayRdbParallel)

	ctx, cancel := context.WithCancel(pctx)
	defer cancel()

	nsize := reader.Size()
	var readBytes atomic.Int64
	fullDone := false
	startTime := time.Now()

	statFn := func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-time.After(5 * time.Second):
			}
			rByte := readBytes.Load()
			ro.logger.Infof("sync rdb process : cost(%v), total(%d), read(%d), progress(%3d%%), keys(%d), filtered(%d)",
				time.Since(startTime), nsize, rByte, 100*rByte/nsize, ro.rdbSendCounterRt.Load(), ro.rdbFilterCounterRt.Load())
			fullSyncProgress.Set(100*float64(rByte)/float64(nsize), ro.cfg.InputName)
		}
	}
	defer func() {
		if fullDone {
			rByte := readBytes.Load()
			ro.logger.Infof("sync rdb process : cost(%v), total(%d), read(%d), progress(%3d%%), keys(%d), filtered(%d)",
				time.Since(startTime), nsize, rByte, 100, ro.rdbSendCounterRt.Load(), ro.rdbFilterCounterRt.Load())
			fullSyncProgress.Set(100, ro.cfg.InputName)
			ro.logger.Infof("sync rdb done")
		} else {
			ro.logger.Errorf("sync rdb aborted")
		}
	}()

	rdbPipe := rdb.ParseRdbContext(ctx, reader.IoReader(), &readBytes, config.RdbPipeSize, ro.rdbParseOptions()...)
	useBisyncGlobalLane := ro.bisyncEnabled() && ro.cfg.Redis.IsCluster()
	errChanSize := ro.cfg.ReplayRdbParallel + 1
	if useBisyncGlobalLane {
		errChanSize++
	}
	errChan := make(chan error, errChanSize)

	pipeSize := config.RdbPipeSize / ro.cfg.ReplayRdbParallel
	if pipeSize < 1 {
		pipeSize = 1
	}
	var pipes []chan *rdb.BinEntry
	for i := 0; i < ro.cfg.ReplayRdbParallel; i++ {
		pipes = append(pipes, make(chan *rdb.BinEntry, pipeSize))
	}
	pipeLen := uint32(len(pipes))
	var globalPipe chan *rdb.BinEntry
	if useBisyncGlobalLane {
		globalPipe = make(chan *rdb.BinEntry, pipeSize)
	}

	distributeTask := func() error {
		var e *rdb.BinEntry
		var ok bool
		var idx uint32
		for {
			select {
			case e, ok = <-rdbPipe:
				if !ok {
					if err := ctx.Err(); err != nil {
						return err
					}
					return io.ErrUnexpectedEOF
				}
				if e.Err != nil { // @TODO corrupted data
					return e.Err
				}
				if e.Done {
					return nil
				}

				if useBisyncGlobalLane && ro.bisyncRdbIsGlobalEntry(e) {
					select {
					case globalPipe <- e:
					case <-ctx.Done():
						return ctx.Err()
					}
					continue
				}

				if len(e.Key) > 0 {
					idx = util.FnvHash(e.Key) % pipeLen
				} else if e.FirstBin() {
					// An empty Redis key can also span bins. Its continuations
					// need the first bin's worker and existing-key decision.
					idx = (idx + 1) % pipeLen
				}
				select {
				case pipes[idx] <- e:
				case <-ctx.Done():
					return ctx.Err()
				}
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}

	usync.SafeGo(func() {
		defer func() {
			for _, pipe := range pipes {
				close(pipe)
			}
			if globalPipe != nil {
				close(globalPipe)
			}
		}()
		errChan <- distributeTask()
	}, func(i interface{}) {
		errChan <- fmt.Errorf("panic: %v", i)
	})

	for i := 0; i < ro.cfg.ReplayRdbParallel; i++ {
		pp := pipes[i]
		usync.SafeGo(func() {
			if ro.bisyncEnabled() {
				errChan <- ro.rdbReplayBisync(ctx, reader.RunId(), reader.Left(), pp)
				return
			}
			errChan <- ro.rdbReplay(ctx, pp)
		}, func(i interface{}) {
			errChan <- fmt.Errorf("panic: %v", i)
		})
	}
	if globalPipe != nil {
		usync.SafeGo(func() {
			errChan <- ro.rdbReplayBisyncGlobal(ctx, reader.RunId(), reader.Left(), globalPipe)
		}, func(i interface{}) {
			errChan <- fmt.Errorf("panic: %v", i)
		})
	}
	usync.SafeGo(statFn, nil)

	errs := []error{}
	for i := 0; i < cap(errChan); i++ {
		err := <-errChan
		if err != nil {
			cancel()
			errs = append(errs, err)
		}
	}

	if len(errs) > 0 {
		err := errors.Join(errs...)
		ro.logger.Errorf("send rdb ERROR : runId(%s), offset(%d), size(%d), error(%v)", reader.RunId(), reader.Left(), reader.Size(), errs[0])
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := ro.setRdbCheckpoint(ctx, reader.RunId(), reader.Left(), config.Version); err != nil {
		return err
	}
	fullDone = true
	return nil
}

func (ro *RedisOutput) setRdbCheckpoint(ctx context.Context, runID string, offset int64, version string) error {
	checkpointKv := &checkpoint.CheckpointInfo{
		Key: ro.cfg.CheckpointName, RunId: runID, Offset: offset, Version: version,
	}
	if ro.bisyncEnabled() {
		generation := ro.bisyncGeneration.Load() + 1
		if generation <= 0 {
			return fmt.Errorf("bisync RDB generation exhausted")
		}
		checkpointKv.BisyncGeneration = generation
		checkpointKv.BisyncRootRunID = runID
	}
	if err := ro.setCheckpoint(ctx, checkpointKv); err != nil {
		return err
	}
	if ro.bisyncEnabled() {
		ro.setBisyncLater(nil)
		ro.bisyncGeneration.Store(checkpointKv.BisyncGeneration)
		ro.bisyncSeq.Store(0)
		ro.bisyncOffset.Store(offset)
	}
	return nil
}

func (ro *RedisOutput) setCheckpoint(ctx context.Context, checkpointKv *checkpoint.CheckpointInfo) error {

	// Bisync always persists its slot metadata. Its RDB boundary must
	// survive a crash even before the first journal or latest is written.
	if !ro.cfg.EnableResumeFromBreakPoint && !ro.bisyncEnabled() {
		ro.cpGuard.Lock()
		ro.checkpointInMem = *checkpointKv
		ro.cpGuard.Unlock()
		return nil
	}

	err := util.RetryLinearJitter(ctx, func() error {
		cli, err := ro.NewRedisConn(ctx)
		if err != nil {
			return err
		}
		defer cli.Close()
		return checkpoint.SetCheckpoint(cli, checkpointKv)
	}, 5, time.Second*2, 0.3)
	ro.logger.Log(err, "set checkpoint : checkpoint(%v), err(%v)", checkpointKv, err)
	return err
}

func (ro *RedisOutput) NewRedisConn(ctx context.Context) (conn client.Redis, err error) {
	if ro.newRedisConn != nil {
		return ro.newRedisConn(ctx)
	}
	conn, err = client.NewRedis(ro.cfg.Redis)
	if err != nil {
		ro.logger.Errorf("new redis error : redis(%v), err(%v)", ro.cfg.Redis.Addresses, err)
	}
	return conn, err
}

func (ro *RedisOutput) NewRedisConnToAddress(ctx context.Context, addr string) (conn client.Redis, err error) {
	if ro.newRedisConnToAddress != nil {
		return ro.newRedisConnToAddress(ctx, addr)
	}

	cfg := ro.cfg.Redis
	cfg.Addresses = config.SliceString{addr}
	cfg.Type = config.RedisTypeStandalone
	cfg.Otype = config.RedisTypeStandalone

	conn, err = client.NewRedis(cfg)
	if err != nil {
		ro.logger.Errorf("new redis by address error : redis(%s), err(%v)", addr, err)
	}
	return conn, err
}

func (ro *RedisOutput) sendAof(ctx context.Context, runId string, reader *bufio.Reader, offset int64, nsize int64) (err error) {
	ro.logger.Infof("send aof : runId(%s), offset(%d), size(%d)", runId, offset, nsize)

	if ro.bisyncEnabled() {
		return ro.sendAofBisync(ctx, runId, reader, offset, nsize)
	}

	sendBuf := make(chan cmdExecution, ro.cfg.BatchCmdCount*10)
	replayQuit := usync.NewWaitCloserFromContext(ctx, nil)
	// @TODO fetch source offset, calculate gap between source and output
	//go ro.fetchOffset()

	usync.SafeGo(func() {
		err := ro.parseAofCommand(replayQuit, reader, offset, sendBuf)
		if err != nil {
			replayQuit.Close(err)
		}
	}, func(i interface{}) { replayQuit.Close(fmt.Errorf("panic: %v", i)) })

	var conn client.Redis
	err = util.RetryLinearJitter(ctx, func() error {
		conn, err = ro.NewRedisConn(ctx)
		if err != nil {
			ro.logger.Errorf("aof new redis : %v", err)
		}
		return err
	}, 3, time.Second*2, 0.3)
	if err != nil {
		//err = errors.Join(ErrRestart, err) // check typology
		return
	}
	defer conn.Close()

	// send cmds and check result sequentially, maybe client get connection from pool, result in inconsitent of commands
	// if ro.cfg.CanTransaction {
	// 	err = ro.sendCmdsInTransaction(replayQuit, conn, runId, sendBuf)
	// } else {
	// 	err = ro.sendCmds(replayQuit, conn, runId, sendBuf)
	// }
	err = ro.sendCmdsBatch(replayQuit, conn, runId, offset, sendBuf, ro.cfg.CanTransaction, ro.cfg.ReplayPipeline)

	replayQuit.Close(err)
	return replayQuit.Error()
}

func (ro *RedisOutput) parseAofCommand(replayQuit usync.WaitCloser, reader *bufio.Reader, startOffset int64, sendBuf chan cmdExecution) error {
	var (
		currentDB = -1
		bypass    = false
		newArgv   [][]byte
		reject    bool
	)
	defer ro.logger.Infof("command parser is stopped")

	if ro.startDbId > 0 { // select db
		select {
		case sendBuf <- buildSelectCmdExecution(ro.startDbId, startOffset):
		case <-replayQuit.Context().Done():
			return nil
		}
	}

	syncDelayTestkey := []byte(ro.cfg.SyncDelayTestKey)

	decoder := client.NewDecoder(reader)

	for !replayQuit.IsClosed() {
		ignoresentinel := false
		ignoreCmd := false
		selectDB := -1

		resp, incrOffset, err := client.MustDecodeOpt(decoder)
		if err != nil {
			if errors.Is(err, pkgCommon.ErrCorrupted) {
				ro.logger.Errorf("decode error : err(%v)", err)
			} else if errors.Is(err, io.EOF) {
				return err
			} else {
				ro.logger.Errorf("decode error : err(%v)", err)
			}
			return errors.Join(ErrCorrupted, err)
		}

		sCmd, argv, err := client.ParseArgs(resp) // lower case
		if err != nil {
			err = fmt.Errorf("parse error : input(%s), err(%w)", ro.cfg.InputName, err)
			ro.logger.Errorf("%s", err.Error())
			return errors.Join(ErrCorrupted, err)
		}
		aofCmdCounter.Inc(ro.cfg.InputName)

		// filter db, filter command, filter key
		if sCmd != "ping" {
			if strings.EqualFold(sCmd, "select") {
				if len(argv) != 1 {
					err = fmt.Errorf("syncer(%s) : select command len(args) is %d", ro.cfg.InputName, len(argv))
					ro.logger.Errorf("%s", err.Error())
					return err
				}
				n, err := strconv.Atoi(util.BytesToString(argv[0]))
				if err != nil {
					err = fmt.Errorf("syncer(%s) parse db error : db(%s), err(%w)", ro.cfg.InputName, argv[0], err)
					ro.logger.Errorf("%s", err.Error())
					return err
				}
				bypass = ro.outFilter.FilterDb(n) // filter following commands
				selectDB = n
			} else if ro.outFilter.FilterCmd(sCmd) {
				ignoreCmd = true
			} else if strings.EqualFold(sCmd, "publish") && strings.EqualFold(string(argv[0]), "__sentinel__:hello") {
				ignoresentinel = true
			}

			if bypass || ignoreCmd || ignoresentinel {
				ro.filterCounterAdd(1)
				continue
			}
		}

		newArgv, reject = ro.outFilter.FilterCmdKey(sCmd, argv)
		if bypass || reject {
			ro.filterCounterAdd(1)
			continue
		}
		if sCmd == "hsetex" && ro.cfg.Redis.Version == "7.4.1" {
			return fmt.Errorf("%w: target Redis %s does not support HSETEX at source offset %d",
				ErrQuit, ro.cfg.Redis.Version, startOffset+incrOffset)
		}

		if selectDB >= 0 {
			if sdb, ok := ro.selectDB(currentDB, selectDB); ok {
				currentDB = sdb
				select {
				case sendBuf <- buildSelectCmdExecution(currentDB, startOffset+incrOffset):
				case <-replayQuit.Context().Done():
					return nil
				}
			} else {
				ro.filterCounterAdd(1)
			}
			continue
		}

		data := make([]interface{}, 0, len(newArgv))
		for _, item := range newArgv {
			data = append(data, item)
		}
		cmdExec := cmdExecution{
			Cmd:    sCmd,
			Args:   data,
			Offset: startOffset + incrOffset,
			Db:     currentDB,
		}
		if len(syncDelayTestkey) > 0 {
			if sCmd == "set" && len(argv) > 0 {
				if bytes.Equal(argv[0], syncDelayTestkey) {
					vals := strings.Split(util.BytesToString(argv[1]), "_")
					if len(vals) == 2 {
						ns, err := strconv.ParseInt((vals[1]), 10, 64)
						if err != nil {
							ro.logger.Errorf("parse int : string(%s), error(%v)", argv[1], err)
						} else {
							cmdExec.syncDelayNs = ns
							cmdExec.syncDelayHost = vals[0]
						}
					}
				}
			}
		}

		select {
		case sendBuf <- cmdExec:
		case <-replayQuit.Context().Done():
			return nil
		}
	}

	return nil
}

func buildSelectCmdExecution(db int, offset int64) cmdExecution {
	return cmdExecution{
		Cmd:    "select",
		Args:   []interface{}{[]byte(strconv.Itoa(db))},
		Offset: offset,
		Db:     db,
	}
}

func (ro *RedisOutput) StartPoint(ctx context.Context, runIds []string) (sp StartPoint, err error) {
	if ro.bisyncEnabled() {
		sp, seq, ok, err := ro.bisyncStartPoint(ctx, runIds)
		if err != nil {
			return sp, err
		}
		if ok {
			ro.startDbId = sp.DbId
			ro.bisyncSeq.Store(seq)
			ro.bisyncOffset.Store(sp.Offset)
			return sp, nil
		}
		ro.bisyncSeq.Store(0)
		sp.Initialize()
		ro.bisyncOffset.Store(sp.Offset)
		return sp, nil
	}

	cpi, dbid, err := ro.checkpoint(ctx, runIds)
	if err != nil {
		return sp, err
	}
	if cpi == nil {
		sp.Initialize()
		return sp, nil
	}
	ro.startDbId = dbid
	return StartPoint{
		DbId:   dbid,
		RunId:  cpi.RunId,
		Offset: cpi.Offset,
	}, nil
}

func (ro *RedisOutput) checkpoint(ctx context.Context, runIds []string) (cpi *checkpoint.CheckpointInfo, dbid int, err error) {
	if !ro.cfg.EnableResumeFromBreakPoint {
		ro.cpGuard.RLock()
		defer ro.cpGuard.RUnlock()
		return &ro.checkpointInMem, 0, nil
	}

	cli, err := ro.NewRedisConn(ctx)
	if err != nil {
		return nil, 0, err
	}
	defer cli.Close()
	cpKv, _dbid, err := checkpoint.GetCheckpoint(cli, ro.cfg.CheckpointName, runIds)
	if err != nil {
		ro.logger.Errorf("get checkpoint error : name(%s), runIds(%v), err(%v)", ro.cfg.CheckpointName, runIds, err)
		return
	}
	cpi = cpKv
	dbid = _dbid

	return
}

func (ro *RedisOutput) sendCmdsBatch(replayWait usync.WaitCloser, conn client.Redis, runId string, startOffset int64,
	sendBuf chan cmdExecution, transactionMode bool, isPipeline bool) error {

	guarded := transactionMode && ro.cfg.EnableResumeFromBreakPoint
	// Keep at most one unresolved ordinary batch per input.
	if guarded {
		isPipeline = false
	}
	confirmedOffset := startOffset
	currentDB := 0
	var queuedByteSize uint64
	var txnStatus txnStatus // transaction status
	var needFlush bool

	cmdQueue := make([]cmdExecution, 0, ro.cfg.BatchCmdCount+1)
	checkpointKv := checkpoint.CheckpointInfo{
		Key:     ro.cfg.CheckpointName,
		RunId:   runId,
		Version: config.Version,
	}
	batchTicker := time.NewTicker(time.Duration(ro.cfg.BatchTicker))
	defer batchTicker.Stop()

	keepaliveTicker := time.NewTicker(time.Duration(ro.cfg.KeepaliveTicker))
	defer keepaliveTicker.Stop()

	cpTicker := ro.cfg.UpdateCheckpointTicker
	if transactionMode {
		cpTicker = time.Hour * 24 * 365 * 100
	}
	updateCpTicker := time.NewTicker(cpTicker)
	defer updateCpTicker.Stop()

	cpInDbs := make(map[int]struct{})

	// transaction : call sendFunc when command is "exec", never break down a transaction
	// non-transaction : call sendFunc when queue is full or ticker is delivered

	transactionLabel := "no"
	if transactionMode {
		transactionLabel = "yes"
	}

	type cmdBatcher struct {
		bt         common.CmdBatcher
		cmdCounter uint
		offset     uint
		delayNs    int64
	}
	var pipeline chan *cmdBatcher

	if isPipeline {
		pipeline = make(chan *cmdBatcher, 2)
		handleError := func(bat *cmdBatcher, err error) {
			if errors.Is(err, common.ErrMove) || errors.Is(err, common.ErrAsk) || errors.Is(err, common.ErrCrossSlots) {
				// @TODO split cmdQueue to different slots for executing,
				if ro.cfg.CanTransaction && ro.cfg.Redis.IsCluster() {
					err = handleDirectError(err)
				}
				ro.logger.Errorf("send error : error(%v), offset(%d)", err, bat.offset)
			}
			failCounter.Add(float64(bat.cmdCounter), ro.cfg.InputName)
			batchSendCounter.Add(1, ro.cfg.InputName, transactionLabel, "error")
			replayWait.Close(err)
		}

		usync.SafeGo(func() {
			var bat *cmdBatcher
			for {
				select {
				case bat = <-pipeline:
				case <-replayWait.Done():
					return
				}
				_, err := bat.bt.Receive()
				if err != nil {
					handleError(bat, err)
					return
				}

				if bat.delayNs > 0 {
					syncDelayGauge.Set(float64(time.Now().UnixNano()-bat.delayNs), ro.cfg.InputName)
				}
				succCounter.Add(float64(bat.cmdCounter), ro.cfg.InputName)
				batchSendCounter.Add(1, ro.cfg.InputName, transactionLabel, "ok")
				ackOffsetGauge.Set(float64(bat.offset), ro.cfg.InputName)
			}
		}, func(i interface{}) { replayWait.Close(fmt.Errorf("panic : %v", i)) })
	}

	sendFuncOnce := func(shouldInTransaction, shouldUpdateCP bool, lastOffset int64) error {
		if len(cmdQueue) == 0 && shouldInTransaction && !shouldUpdateCP {
			return nil
		}

		if guarded {
			db, err := confirmedOrdinaryBatch(conn, checkpointKv, cmdQueue, currentDB, confirmedOffset, lastOffset)
			if err != nil {
				failCounter.Add(float64(len(cmdQueue)), ro.cfg.InputName)
				batchSendCounter.Add(1, ro.cfg.InputName, transactionLabel, "error")
				return handleDirectError(err)
			}
			currentDB, confirmedOffset = db, lastOffset
			sendOffsetGauge.Set(float64(lastOffset), ro.cfg.InputName)
			ackOffsetGauge.Set(float64(lastOffset), ro.cfg.InputName)
			sendSizeCounter.Add(float64(queuedByteSize), ro.cfg.InputName)
			ro.sendCounterAdd(uint(len(cmdQueue)))
			succCounter.Add(float64(len(cmdQueue)), ro.cfg.InputName)
			batchSendCounter.Add(1, ro.cfg.InputName, transactionLabel, "ok")
			for _, cmd := range cmdQueue {
				if cmd.syncDelayNs > 0 {
					syncDelayGauge.Set(float64(time.Now().UnixNano()-cmd.syncDelayNs), ro.cfg.InputName)
					break
				}
			}
			if len(cmdQueue) > int(ro.cfg.BatchCmdCount)*2 {
				cmdQueue = nil
			} else {
				cmdQueue = cmdQueue[:0]
			}
			queuedByteSize = 0
			return nil
		}
		batcher := conn.NewBatcher(isPipeline)
		cmdCounter := uint(0)

		if shouldInTransaction {
			batcher.Put("multi")
		}

		delayNs := int64(0)
		for _, ce := range cmdQueue {
			batcher.Put(ce.Cmd, ce.Args...)
			cmdCounter++
			if ce.syncDelayNs > 0 {
				if delayNs == 0 || delayNs > ce.syncDelayNs {
					delayNs = ce.syncDelayNs
				}
			}
		}

		if shouldUpdateCP {
			if ro.cfg.EnableResumeFromBreakPoint {
				if len(cmdQueue) > 0 {
					lastCmd := cmdQueue[len(cmdQueue)-1]
					if _, ok := cpInDbs[lastCmd.Db]; !ok {
						cpInDbs[lastCmd.Db] = struct{}{}
						batcher.Put("hset", checkpointKv.Key, checkpointKv.RunIdKey(), runId, checkpointKv.VersionKey(), config.Version)
					}
				}
				batcher.Put("hset", checkpointKv.Key, checkpointKv.OffsetKey(), lastOffset)
			} else {
				ro.cpGuard.Lock()
				ro.checkpointInMem.Offset = lastOffset
				ro.cpGuard.Unlock()
			}
		}

		if shouldInTransaction {
			batcher.Put("exec")
		}
		if batcher.Len() == 0 {
			return nil
		}

		var err error
		if isPipeline {
			err = batcher.Dispatch()
		} else {
			_, err = batcher.Exec()
		}

		if err != nil {
			ro.logger.Errorf("exec error %v", err)
			failCounter.Inc(ro.cfg.InputName)
			batchSendCounter.Add(1, ro.cfg.InputName, transactionLabel, "error")
			return err
		}

		sendOffsetGauge.Set(float64(lastOffset), ro.cfg.InputName)
		sendSizeCounter.Add(float64(queuedByteSize), ro.cfg.InputName)
		ro.sendCounterAdd(uint(cmdCounter))

		if isPipeline {
			select {
			case pipeline <- &cmdBatcher{
				bt:         batcher,
				cmdCounter: cmdCounter,
				offset:     uint(lastOffset),
				delayNs:    delayNs,
			}:
			case <-replayWait.Context().Done():
				return replayWait.Error()
			}
		} else {
			if delayNs > 0 {
				syncDelayGauge.Set(float64(time.Now().UnixNano()-delayNs), ro.cfg.InputName)
			}

			succCounter.Add(float64(cmdCounter), ro.cfg.InputName)
			batchSendCounter.Add(1, ro.cfg.InputName, transactionLabel, "ok")
			ackOffsetGauge.Set(float64(lastOffset), ro.cfg.InputName)
		}

		if uint(len(cmdQueue)) > ro.cfg.BatchCmdCount*2 { // avoid occuping huge memory
			cmdQueue = make([]cmdExecution, 0, ro.cfg.BatchCmdCount+1)
		} else {
			cmdQueue = cmdQueue[:0]
		}

		queuedByteSize = 0
		return nil
	}

	sendFunc := func(shouldInTransaction, shouldUpdateCP bool, lastOffset int64) error {
		maxRetries := 0
		for {
			err := sendFuncOnce(shouldInTransaction, shouldUpdateCP, lastOffset)
			if err == nil {
				return err
			}
			if guarded || replayWait.IsClosed() {
				return err
			}
			maxRetries++

			if errors.Is(err, common.ErrMove) || errors.Is(err, common.ErrAsk) || errors.Is(err, common.ErrCrossSlots) {
				// @TODO split cmdQueue to different slots for executing,
				if ro.cfg.CanTransaction && ro.cfg.Redis.IsCluster() {
					return handleDirectError(err)
				}
				if maxRetries < 3 { // retry 3 times, avoid restarting syncer immediately if batch contains a migrating key
					replayWait.Sleep(1 * time.Second)
					continue
				}
				err = handleDirectError(err)
				ro.logger.Errorf("send error : error(%v), offset(%d)", err, lastOffset)
				return err
			} else if isPipeline {
				if maxRetries < 3 { // retry 3 times, avoid restarting syncer immediately if batch contains a migrating key
					replayWait.Sleep(1 * time.Second)
					continue
				}
				ro.logger.Errorf("send error : error(%v), offset(%d)", err, lastOffset)
			}
			return err
		}
	}

	inTransaction := false // in transaction batch, [multi, cmds, exec], don't send to redis separatelly
	lastOffset := startOffset
	for {
		transactionBatch := transactionMode
		shouldUpdateCP := ro.cfg.EnableResumeFromBreakPoint && transactionMode
		select {
		case item, ok := <-sendBuf:
			if !ok {
				return nil
			}
			length := len(item.Cmd)
			for i := range item.Args {
				length += len(item.Args[i].([]byte))
			}

			previousOffset := lastOffset
			lastOffset = item.Offset
			if item.Cmd == "ping" { // skip ping command, keepaliveTicker handle it[multi/exec, ping issue for cluster]
				continue
			}

			txnStatus, needFlush = transactionStatus(item.Cmd, txnStatus)
			if transactionMode {
				if needFlush {
					// MULTI and SELECT begin a new boundary. Only EXEC closes
					// the source transaction and belongs to the batch being flushed.
					flushOffset := lastOffset
					if guarded && txnStatus != txnStatusCommit {
						flushOffset = previousOffset
					}
					err := sendFunc(transactionBatch, shouldUpdateCP, flushOffset)
					if err != nil {
						return err
					}
					needFlush = false
					inTransaction = false
				}

				// @TODO append multi/exec to cmdQueue if all commands are in the same slot
				if txnStatus != txnStatusBegin && txnStatus != txnStatusCommit {
					cmdQueue = append(cmdQueue, item)
					queuedByteSize += uint64(length)
					if guarded && txnStatus == txnStatusBarrier {
						needFlush = true
					}
				} else if txnStatus == txnStatusBegin {
					inTransaction = true
				}

			} else {
				// @TODO
				// 1. ignore multi/exec, maybe inconsistent
				// 2. send multi/exec, report error [cross slot]
				if txnStatus == txnStatusBegin {
					continue
				} else if txnStatus == txnStatusCommit {
					needFlush = true
				} else {
					cmdQueue = append(cmdQueue, item)
					queuedByteSize += uint64(length)
				}
			}
		case <-batchTicker.C:
			if !needFlush && !inTransaction && (len(cmdQueue) > 0) {
				needFlush = true
			}
		case <-keepaliveTicker.C:
			if !inTransaction && !needFlush {
				if len(cmdQueue) == 0 {
					cmdQueue = append(cmdQueue, cmdExecution{
						Cmd:    "ping",
						Offset: lastOffset,
					})
					// ping and update offset, ping a random node, so maybe cross slots
					transactionBatch = false
				}
				needFlush = true
			}
		case <-updateCpTicker.C:
			// in non-transaction model, should flush pending commands before update checkpoint,
			// avoid the case that update checkpoint succeeds but the commands execution fails
			if !inTransaction && !transactionBatch {
				needFlush = true
				shouldUpdateCP = true
			}
		case <-replayWait.Done():
			if !inTransaction && !transactionBatch {
				needFlush = true
				shouldUpdateCP = true
			}
		}

		if guarded && conn.RedisType() == config.RedisTypeCluster && !inTransaction && len(cmdQueue) > 0 {
			needFlush = true
		}
		if !needFlush && !inTransaction &&
			(uint(len(cmdQueue)) >= ro.cfg.BatchCmdCount ||
				queuedByteSize >= ro.cfg.BatchBufferSize) {
			needFlush = true
		}

		if needFlush {
			// @TODO non-transaction : update checkpoint everytime, update checkpoint is a hotspot operation
			err := sendFunc(transactionBatch, shouldUpdateCP, lastOffset)
			if err != nil {
				return err
			}
			needFlush = false
			inTransaction = false
		}
		if replayWait.IsClosed() {
			return nil
		}
	}
}

func (ro *RedisOutput) selectDB(currentDB int, originDB int) (int, bool) {
	if originDB == -1 {
		return currentDB, false
	}
	targetDB := originDB
	if ro.cfg.TargetDb != -1 { // highest priority
		targetDB = ro.cfg.TargetDb
	} else if tdb, ok := ro.cfg.TargetDbMap[originDB]; ok {
		targetDB = tdb
	}

	return targetDB, targetDB != currentDB
}

func handleDirectError(err error) error {
	if errors.Is(err, common.ErrMove) || errors.Is(err, common.ErrAsk) {
		return errors.Join(ErrRedisTypologyChanged, err)
	}
	if errors.Is(err, common.ErrCrossSlots) {
		return errors.Join(ErrBreak, err)
	}
	return err
}
