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
	"time"

	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/collections"
	"github.com/mgtv-tech/redis-GunYu/pkg/digest"
	"github.com/mgtv-tech/redis-GunYu/pkg/filter"
	"github.com/mgtv-tech/redis-GunYu/pkg/log"
	"github.com/mgtv-tech/redis-GunYu/pkg/metric"
	redispkg "github.com/mgtv-tech/redis-GunYu/pkg/redis"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/checkpoint"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	rediscommon "github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	usync "github.com/mgtv-tech/redis-GunYu/pkg/sync"
	"github.com/mgtv-tech/redis-GunYu/pkg/util"
)

var (
	bisyncUnitBuildCounter = metric.NewCounterVec(metric.CounterVecOpts{
		Namespace: config.AppName,
		Subsystem: "output",
		Name:      "bisync_unit_build",
		Labels:    []string{"input", "result"},
	})
	bisyncTxnCommitCounter = metric.NewCounterVec(metric.CounterVecOpts{
		Namespace: config.AppName,
		Subsystem: "output",
		Name:      "bisync_txn_commit",
		Labels:    []string{"input", "result"},
	})
	bisyncSingleSlotFailCounter = metric.NewCounterVec(metric.CounterVecOpts{
		Namespace: config.AppName,
		Subsystem: "output",
		Name:      "bisync_single_slot_fail",
		Labels:    []string{"input"},
	})
	bisyncTxnSuppressCounter = metric.NewCounterVec(metric.CounterVecOpts{
		Namespace: config.AppName,
		Subsystem: "output",
		Name:      "bisync_txn_suppress",
		Labels:    []string{"input", "result"},
	})
	bisyncFrontierSeqGauge = metric.NewGaugeVec(metric.GaugeVecOpts{
		Namespace: config.AppName,
		Subsystem: "output",
		Name:      "bisync_frontier_seq",
		Labels:    []string{"input"},
	})
	bisyncFrontierOffsetGauge = metric.NewGaugeVec(metric.GaugeVecOpts{
		Namespace: config.AppName,
		Subsystem: "output",
		Name:      "bisync_frontier_offset",
		Labels:    []string{"input"},
	})
	bisyncFrontierRebuildGauge = metric.NewGaugeVec(metric.GaugeVecOpts{
		Namespace: config.AppName,
		Subsystem: "output",
		Name:      "bisync_frontier_rebuild_seconds",
		Labels:    []string{"input"},
	})
	bisyncCommitBacklogGauge = metric.NewGaugeVec(metric.GaugeVecOpts{
		Namespace: config.AppName,
		Subsystem: "output",
		Name:      "bisync_commit_backlog",
		Labels:    []string{"input"},
	})
	bisyncCommitGCCounter = metric.NewCounterVec(metric.CounterVecOpts{
		Namespace: config.AppName,
		Subsystem: "output",
		Name:      "bisync_commit_gc",
		Labels:    []string{"input"},
	})
)

type bisyncAofCommand struct {
	// bisync 在 AOF 解析阶段先把原始命令抽象成这个中间结构，
	// 后续无论是单条命令还是 MULTI/EXEC 事务，都会统一走 replay unit 构建逻辑。
	Cmd           string
	Args          [][]byte
	Db            int
	EndOffset     int64
	syncDelayNs   int64
	syncDelayHost string
}

type bisyncReplayUnit struct {
	// replay unit 是 bisync 的最小提交单元：
	// 一个 unit 内的业务命令必须可以路由到同一个 slot，
	// 并且会和 marker/commit record 一起写入，作为“可抑制的镜像事务”存在。
	Seq         int64
	StartOffset int64
	EndOffset   int64
	Slot        uint16
	SlotTag     string
	Digest      string
	SourceTxn   bool
	Commands    []bisyncAofCommand
}

type bisyncSlotMode struct {
	// cluster 模式要求严格单 slot；
	// standalone 模式没有 slot 约束，这里用 forceSlot=0 把控制面和数据面统一成同一套代码路径。
	forceSlot      *uint16
	allowCrossSlot bool
}

type bisyncCommandKeyResolver func(string, [][]byte) ([]string, bool, error)

type bisyncCommandKeyIntrospector interface {
	IterateNodes(func(string, interface{}, error), string, ...interface{})
}

type bisyncCommitResult struct {
	unit   *bisyncReplayUnit
	record *checkpoint.BisyncCommitRecord
	err    error
}

type bisyncPipelineDispatch struct {
	unit    *bisyncReplayUnit
	record  *checkpoint.BisyncCommitRecord
	batcher rediscommon.CmdBatcher
	queued  int
	guard   replayGuard
}

var bisyncPendingCompactOptions = collections.CompactMapOptions{
	RebuildMinPeak:  1024,
	SparseShrinkDiv: 4,
	EmptyResetCap:   64,
}

const (
	bisyncFrontierFlushUnitThreshold = 512
	bisyncFrontierFlushInterval      = 100 * time.Millisecond
)

type bisyncFrontierCoordinator struct {
	// `parallel` 模式下，命令提交顺序和“确认完成”的顺序可能不同，
	// coordinator 负责把乱序完成的 commit record 收敛成连续 frontier。
	conn           client.Redis
	key            string
	checkpointName string
	logger         log.Logger
	inputName      string
	frontier       checkpoint.BisyncFrontierSnapshot
	pending        *collections.CompactMap[int64, *checkpoint.BisyncCommitRecord]
	advanced       []*checkpoint.BisyncCommitRecord
	lastFlush      time.Time
}

func (ro *RedisOutput) bisyncEnabled() bool {
	return ro.cfg.BisyncEnabled
}

func (ro *RedisOutput) bisyncCheckpointName() string {
	return ro.cfg.CheckpointName
}

func bisyncDigest(cmds []bisyncAofCommand) string {
	// digest 用于把 marker / record / business commands 绑成同一个提交事实，
	// 接收端识别镜像事务时会重新计算并比对这个摘要。
	sum := digest.New()
	for _, cmd := range cmds {
		_, _ = sum.Write([]byte(cmd.Cmd))
		_, _ = sum.Write([]byte{0})
		for _, arg := range cmd.Args {
			_, _ = sum.Write([]byte(strconv.Itoa(len(arg))))
			_, _ = sum.Write([]byte{':'})
			_, _ = sum.Write(arg)
			_, _ = sum.Write([]byte{0})
		}
		_, _ = sum.Write([]byte{1})
	}
	return fmt.Sprintf("%016x", sum.Sum64())
}

func bisyncCommandSummary(cmds []bisyncAofCommand) string {
	parts := make([]string, 0, len(cmds))
	for _, cmd := range cmds {
		parts = append(parts, cmd.Cmd)
	}
	return strings.Join(parts, ",")
}

func (unit *bisyncReplayUnit) byteSize() uint64 {
	size := uint64(0)
	for _, cmd := range unit.Commands {
		size += uint64(len(cmd.Cmd))
		for _, arg := range cmd.Args {
			size += uint64(len(arg))
		}
	}
	return size
}

func (unit *bisyncReplayUnit) syncDelayNs() int64 {
	delay := int64(0)
	for _, cmd := range unit.Commands {
		if cmd.syncDelayNs > 0 && (delay == 0 || cmd.syncDelayNs < delay) {
			delay = cmd.syncDelayNs
		}
	}
	return delay
}

func (unit *bisyncReplayUnit) syncDelayHost() string {
	for _, cmd := range unit.Commands {
		if cmd.syncDelayHost != "" {
			return cmd.syncDelayHost
		}
	}
	return roEmptyString
}

const roEmptyString = ""

func bisyncArgsToInterfaces(args [][]byte) []interface{} {
	ret := make([]interface{}, 0, len(args))
	for _, arg := range args {
		ret = append(ret, arg)
	}
	return ret
}

func defaultBisyncCommandKeyResolver(cmd string, args [][]byte) ([]string, bool, error) {
	keys, ok := filter.CommandKeys(cmd, args)
	return keys, ok, nil
}

func resolveBisyncCommandKeys(cli bisyncCommandKeyIntrospector, cmd string, args [][]byte) ([]string, bool, error) {
	keys, ok := filter.CommandKeys(cmd, args)
	if ok {
		return keys, true, nil
	}
	if cli == nil {
		return nil, false, nil
	}

	var (
		mu        sync.Mutex
		resolved  []string
		found     bool
		firstErr  error
		queryArgs = make([]interface{}, 0, len(args)+2)
	)
	queryArgs = append(queryArgs, "getkeys", cmd)
	queryArgs = append(queryArgs, bisyncArgsToInterfaces(args)...)

	cli.IterateNodes(func(addr string, reply interface{}, err error) {
		mu.Lock()
		defer mu.Unlock()
		if found {
			return
		}
		if err != nil {
			if firstErr == nil {
				firstErr = fmt.Errorf("node(%s) command getkeys failed: %w", addr, err)
			}
			return
		}
		keysReply, replyErr := rediscommon.Strings(reply, nil)
		if replyErr != nil {
			if firstErr == nil {
				firstErr = fmt.Errorf("node(%s) decode command getkeys reply failed: %w", addr, replyErr)
			}
			return
		}
		if len(keysReply) == 0 {
			return
		}
		resolved = keysReply
		found = true
	}, "command", queryArgs...)

	if found {
		return resolved, true, nil
	}
	if firstErr != nil {
		return nil, false, firstErr
	}
	return nil, false, nil
}

func buildBisyncReplayUnit(seq, startOffset int64, endOffset int64, sourceTxn bool, cmds []bisyncAofCommand) (*bisyncReplayUnit, error) {
	return buildBisyncReplayUnitWithMode(seq, startOffset, endOffset, sourceTxn, defaultBisyncCommandKeyResolver, cmds, bisyncSlotMode{})
}

func buildBisyncReplayUnitWithResolver(seq, startOffset int64, endOffset int64, sourceTxn bool, resolver bisyncCommandKeyResolver, cmds []bisyncAofCommand) (*bisyncReplayUnit, error) {
	return buildBisyncReplayUnitWithMode(seq, startOffset, endOffset, sourceTxn, resolver, cmds, bisyncSlotMode{})
}

func buildBisyncReplayUnitWithMode(seq, startOffset int64, endOffset int64, sourceTxn bool, resolver bisyncCommandKeyResolver, cmds []bisyncAofCommand, slotMode bisyncSlotMode) (*bisyncReplayUnit, error) {
	// cmds ownership is transferred to the returned replay unit on success.
	// Callers must not mutate or reuse the command slice after building a unit.
	if len(cmds) == 0 {
		return nil, fmt.Errorf("empty replay unit")
	}
	if resolver == nil {
		resolver = defaultBisyncCommandKeyResolver
	}
	var (
		slot      uint16
		slotKnown bool
		keysSeen  int
	)
	if slotMode.forceSlot != nil {
		slot = *slotMode.forceSlot
		slotKnown = true
	}
	for _, cmd := range cmds {
		// 方案一要求 replay unit 的所有业务 key 都能确定路由，
		// 这样才能保证 marker、业务命令和 checkpoint 元数据落到同一个 slot。
		keys, ok, err := resolver(cmd.Cmd, cmd.Args)
		if err != nil {
			return nil, fmt.Errorf("resolve keys for command(%s) failed: %w", cmd.Cmd, err)
		}
		if !ok {
			return nil, fmt.Errorf("command(%s) is not slot-routable in scheme1", cmd.Cmd)
		}
		if len(keys) == 0 {
			return nil, fmt.Errorf("command(%s) has no routed keys in scheme1", cmd.Cmd)
		}
		for idx, key := range keys {
			keySlot := redispkg.KeyToSlot(key)
			if !slotKnown && idx == 0 {
				slot = keySlot
				slotKnown = true
			} else if slotMode.forceSlot == nil && !slotMode.allowCrossSlot && keySlot != slot {
				return nil, fmt.Errorf("command(%s) is cross-slot: key(%s) slot(%d) != slot(%d)", cmd.Cmd, key, keySlot, slot)
			}
			keysSeen++
		}
	}
	if keysSeen == 0 || !slotKnown {
		return nil, fmt.Errorf("no business keys in replay unit")
	}

	return &bisyncReplayUnit{
		Seq:         seq,
		StartOffset: startOffset,
		EndOffset:   endOffset,
		Slot:        slot,
		SlotTag:     checkpoint.BisyncSlotTag(slot),
		Digest:      bisyncDigest(cmds),
		SourceTxn:   sourceTxn,
		Commands:    cmds,
	}, nil
}

func (ro *RedisOutput) bisyncSlotMode() bisyncSlotMode {
	// standalone 复用 scheme1 的事务打包逻辑，但不需要跨 slot 校验；
	// cluster 则保持默认的“单 slot 强约束”。
	if ro.cfg.Redis.IsCluster() {
		return bisyncSlotMode{}
	}
	slot := uint16(0)
	return bisyncSlotMode{
		forceSlot:      &slot,
		allowCrossSlot: true,
	}
}

func isBisyncMarkerCommand(cmd bisyncAofCommand) bool {
	// mirrored transaction 的入口特征是第一条控制命令写入 marker。
	if strings.ToLower(cmd.Cmd) != "set" || len(cmd.Args) < 2 {
		return false
	}
	key := util.BytesToString(cmd.Args[0])
	return checkpoint.IsBisyncMarkerKey(key)
}

func parseBisyncMarkerCommand(cmd bisyncAofCommand) (*checkpoint.BisyncMarker, bool) {
	// mirrored transaction 的入口特征是第一条控制命令写入 marker。
	if strings.ToLower(cmd.Cmd) != "set" || len(cmd.Args) < 2 {
		return nil, false
	}
	key := util.BytesToString(cmd.Args[0])
	if !checkpoint.IsBisyncMarkerKey(key) {
		return nil, false
	}
	marker, err := checkpoint.DecodeBisyncMarker(util.BytesToString(cmd.Args[1]))
	if err != nil {
		return nil, false
	}
	return marker, true
}

func isBisyncNamespaceKey(key string) bool {
	return strings.HasPrefix(key, checkpoint.BisyncKeyPrefix+":") || strings.HasPrefix(key, config.CheckpointKey)
}

func isBisyncControlCommand(cmd bisyncAofCommand) bool {
	keys, ok := filter.CommandKeys(cmd.Cmd, cmd.Args)
	if !ok || len(keys) == 0 {
		return false
	}
	for _, key := range keys {
		if !isBisyncNamespaceKey(key) {
			return false
		}
	}
	return true
}

func isBisyncControlTransaction(cmds []bisyncAofCommand) bool {
	for _, cmd := range cmds {
		if !isBisyncControlCommand(cmd) {
			return false
		}
	}
	return len(cmds) > 0
}

func bisyncTxnDebugSummary(cmds []bisyncAofCommand) string {
	parts := make([]string, 0, len(cmds))
	for _, cmd := range cmds {
		key := ""
		if len(cmd.Args) > 0 {
			key = util.BytesToString(cmd.Args[0])
		}
		parts = append(parts, fmt.Sprintf("%s(%s)", cmd.Cmd, key))
	}
	return strings.Join(parts, ",")
}

func (ro *RedisOutput) parseAofReplayUnits(replayQuit usync.WaitCloser, reader *bufio.Reader, startOffset int64, unitBuf chan *bisyncReplayUnit) error {
	defer close(unitBuf)
	defer ro.logger.Infof("scheme1 replay-unit parser is stopped")
	keyResolver, closeResolver := ro.newBisyncCommandKeyResolver()
	defer closeResolver()

	var (
		currentDB     = -1
		bypass        = false
		prevOffset    = startOffset
		nextUnitSeq   = ro.bisyncSeq.Load() + 1
		inTxn         = false
		firstInTxn    bool
		mirroredTxn   bool
		expiredMarker string
		txnStart      int64
		txnCommands   []bisyncAofCommand
	)

	syncDelayTestkey := []byte(ro.cfg.SyncDelayTestKey)
	decoder := client.NewDecoder(reader)

	emitUnit := func(unit *bisyncReplayUnit) error {
		select {
		case unitBuf <- unit:
			return nil
		case <-replayQuit.Context().Done():
			return replayQuit.Error()
		}
	}

	makeCmd := func(cmd string, argv [][]byte, endOffset int64) bisyncAofCommand {
		aofCmd := bisyncAofCommand{
			Cmd:       cmd,
			Args:      argv,
			Db:        currentDB,
			EndOffset: endOffset,
		}
		if len(syncDelayTestkey) > 0 && cmd == "set" && len(argv) > 1 && bytes.Equal(argv[0], syncDelayTestkey) {
			// 保留现有 sync-delay 探针语义，方便 bisync 路径继续观测端到端延迟。
			vals := strings.Split(util.BytesToString(argv[1]), "_")
			if len(vals) == 2 {
				if ns, err := strconv.ParseInt(vals[1], 10, 64); err == nil {
					aofCmd.syncDelayNs = ns
					aofCmd.syncDelayHost = vals[0]
				}
			}
		}
		return aofCmd
	}

	for !replayQuit.IsClosed() {
		resp, incrOffset, err := client.MustDecodeOpt(decoder)
		if err != nil {
			if errors.Is(err, io.EOF) && inTxn {
				return errors.Join(ErrCorrupted, fmt.Errorf("unexpected EOF while parsing transaction"))
			}
			if errors.Is(err, io.EOF) {
				return err
			}
			return errors.Join(ErrCorrupted, err)
		}

		endOffset := startOffset + incrOffset
		sCmd, argv, err := client.ParseArgs(resp)
		if err != nil {
			return errors.Join(ErrCorrupted, fmt.Errorf("parse error: %w", err))
		}
		aofCmdCounter.Inc(ro.cfg.InputName)

		if sCmd == "multi" {
			// MULTI 本身不是业务命令，只是后续 unit 的边界。
			if inTxn {
				return errors.Join(ErrCorrupted, fmt.Errorf("nested MULTI is not supported"))
			}
			inTxn = true
			firstInTxn = true
			mirroredTxn = false
			expiredMarker = ""
			txnStart = prevOffset
			txnCommands = make([]bisyncAofCommand, 0, ro.cfg.BatchCmdCount)
			prevOffset = endOffset
			continue
		}
		if sCmd == "exec" {
			if !inTxn {
				return errors.Join(ErrCorrupted, fmt.Errorf("EXEC without MULTI"))
			}
			if mirroredTxn || isBisyncControlTransaction(txnCommands) {
				// 已镜像过的事务直接吞掉，避免左右互相回放形成闭环。
				// GC transactions have no marker; their namespace-only writes
				// must also be suppressed or GC generates more replay journals.
				bisyncTxnSuppressCounter.Add(1, ro.cfg.InputName, "ok")
				inTxn = false
				txnCommands = nil
				prevOffset = endOffset
				continue
			}
			bisyncTxnSuppressCounter.Add(1, ro.cfg.InputName, "miss")
			if len(txnCommands) > 0 {
				// 原始事务在 scheme1 中会被整体打成一个 replay unit，
				// 从而保证提交时 marker / business / record 同事务落地。
				unit, err := buildBisyncReplayUnitWithMode(nextUnitSeq, txnStart, endOffset, true, keyResolver, txnCommands, ro.bisyncSlotMode())
				if err != nil {
					bisyncUnitBuildCounter.Add(1, ro.cfg.InputName, "error")
					bisyncSingleSlotFailCounter.Inc(ro.cfg.InputName)
					return fmt.Errorf("build replay unit failed: seq(%d), offsets(%d,%d), cmds(%s), err(%w)", nextUnitSeq, txnStart, endOffset, bisyncCommandSummary(txnCommands), err)
				}
				if err := emitUnit(unit); err != nil {
					return err
				}
				bisyncUnitBuildCounter.Add(1, ro.cfg.InputName, "ok")
				nextUnitSeq++
				txnCommands = nil
			}
			inTxn = false
			prevOffset = endOffset
			continue
		}

		// A lazy expiry can propagate DEL/UNLINK of the old marker immediately
		// before SET of that same marker. Inspect raw commands before filtering.
		if inTxn && expiredMarker != "" {
			if sCmd == "set" && len(argv) >= 2 && string(argv[0]) == expiredMarker {
				marker, ok := parseBisyncMarkerCommand(bisyncAofCommand{Cmd: sCmd, Args: argv})
				mirroredTxn = ok && marker.Version != "" && marker.RunID != "" && marker.Digest != ""
			}
			expiredMarker = ""
		} else if inTxn && firstInTxn && sCmd != "select" && sCmd != "ping" {
			firstInTxn = false
			if (sCmd == "del" || sCmd == "unlink") && len(argv) == 1 && checkpoint.IsBisyncMarkerKey(string(argv[0])) {
				expiredMarker = string(argv[0])
			} else {
				mirroredTxn = isBisyncMarkerCommand(bisyncAofCommand{Cmd: sCmd, Args: argv})
			}
		}

		ignoresentinel := false
		ignoreCmd := false
		selectDB := -1
		if sCmd != "ping" {
			if strings.EqualFold(sCmd, "select") {
				if len(argv) != 1 {
					return fmt.Errorf("syncer(%s): select command len(args)=%d", ro.cfg.InputName, len(argv))
				}
				n, err := strconv.Atoi(util.BytesToString(argv[0]))
				if err != nil {
					return fmt.Errorf("syncer(%s) parse db error: db(%s), err(%w)", ro.cfg.InputName, argv[0], err)
				}
				bypass = ro.outFilter.FilterDb(n)
				selectDB = n
			} else if ro.outFilter.FilterCmd(sCmd) {
				ignoreCmd = true
			} else if strings.EqualFold(sCmd, "publish") && len(argv) > 0 && strings.EqualFold(string(argv[0]), "__sentinel__:hello") {
				ignoresentinel = true
			}
			if bypass || ignoreCmd || ignoresentinel {
				ro.filterCounterAdd(1)
				prevOffset = endOffset
				continue
			}
		}

		if selectDB >= 0 {
			if sdb, ok := ro.selectDB(currentDB, selectDB); ok {
				currentDB = sdb
			}
			prevOffset = endOffset
			continue
		}
		if sCmd == "ping" {
			prevOffset = endOffset
			continue
		}

		newArgv, reject := ro.outFilter.FilterCmdKey(sCmd, argv)
		if bypass || reject {
			ro.filterCounterAdd(1)
			prevOffset = endOffset
			continue
		}

		cmd := makeCmd(sCmd, newArgv, endOffset)
		if inTxn {
			txnCommands = append(txnCommands, cmd)
			prevOffset = endOffset
			continue
		}
		if isBisyncControlCommand(cmd) {
			// 非事务场景下也要跳过控制命令，避免把 bisync 自己写下的元数据再次包装发送。
			prevOffset = endOffset
			continue
		}

		// 非事务命令会退化成“单命令 replay unit”，依然沿用同一套 slot 校验和提交流程。
		unit, err := buildBisyncReplayUnitWithMode(nextUnitSeq, prevOffset, endOffset, false, keyResolver, []bisyncAofCommand{cmd}, ro.bisyncSlotMode())
		if err != nil {
			bisyncUnitBuildCounter.Add(1, ro.cfg.InputName, "error")
			bisyncSingleSlotFailCounter.Inc(ro.cfg.InputName)
			return fmt.Errorf("build replay unit failed: seq(%d), offset(%d), cmd(%s), err(%w)", nextUnitSeq, endOffset, cmd.Cmd, err)
		}
		if err := emitUnit(unit); err != nil {
			return err
		}
		bisyncUnitBuildCounter.Add(1, ro.cfg.InputName, "ok")
		nextUnitSeq++
		prevOffset = endOffset
	}

	return nil
}

func (ro *RedisOutput) newBisyncCommandKeyResolver() (bisyncCommandKeyResolver, func()) {
	var (
		conn     client.Redis
		connErr  error
		connOnce sync.Once
	)

	getConn := func() (client.Redis, error) {
		connOnce.Do(func() {
			conn, connErr = ro.NewRedisConn(context.Background())
		})
		return conn, connErr
	}

	return func(cmd string, args [][]byte) ([]string, bool, error) {
			if keys, ok := filter.CommandKeys(cmd, args); ok {
				return keys, true, nil
			}
			// 静态表覆盖不了的命令，再回退到 Redis COMMAND GETKEYS 做动态解析。
			specConn, err := getConn()
			if err != nil {
				return nil, false, err
			}
			return resolveBisyncCommandKeys(specConn, cmd, args)
		}, func() {
			if conn != nil {
				_ = conn.Close()
			}
		}
}

func (ro *RedisOutput) sendAofBisync(ctx context.Context, runID string, reader *bufio.Reader, offset int64, _ int64) error {
	// AOF bisync 分两段：
	// 1. parser 负责把命令流切成 replay unit；
	// 2. sender 负责按 `sync`、`pipeline` 或 `parallel` 语义提交到目标 Redis。
	unitBuf := make(chan *bisyncReplayUnit, ro.cfg.BatchCmdCount*2)
	replayQuit := usync.NewWaitCloserFromContext(ctx, nil)

	usync.SafeGo(func() {
		if err := ro.parseAofReplayUnits(replayQuit, reader, offset, unitBuf); err != nil {
			replayQuit.Close(err)
		}
	}, func(i interface{}) { replayQuit.Close(fmt.Errorf("panic: %v", i)) })

	var err error
	switch ro.cfg.ReplayMode {
	case config.ReplayModeParallel:
		err = ro.sendBisyncParallel(replayQuit, runID, unitBuf)
	case config.ReplayModePipeline:
		err = ro.sendBisyncPipeline(replayQuit, runID, unitBuf)
	default:
		err = ro.sendBisyncSync(replayQuit, runID, unitBuf)
	}
	replayQuit.Close(err)
	return replayQuit.Error()
}

func (ro *RedisOutput) validateBisyncExecReplies(replies []interface{}, queued int) error {
	if err := rediscommon.CheckTxnRepliesError(replies, queued); err != nil {
		return fmt.Errorf("transaction command reply error: %w", err)
	}
	return nil
}

func (ro *RedisOutput) newBisyncTxnBatcher(conn client.Redis) (rediscommon.CmdBatcher, error) {
	batcher := conn.NewTxnBatcher()
	if batcher == nil {
		return nil, fmt.Errorf("redis client does not support transaction batcher: %T", conn)
	}
	return batcher, nil
}

func (ro *RedisOutput) dispatchBisyncUnit(conn, metadata client.Redis, runID string, unit *bisyncReplayUnit, latestCheckpoint bool) (bisyncPipelineDispatch, error) {
	batcher, err := ro.newBisyncTxnBatcher(conn)
	if err != nil {
		return bisyncPipelineDispatch{}, err
	}

	marker := checkpoint.BisyncMarker{
		Version:     config.Version,
		RunID:       runID,
		SyncerID:    ro.cfg.InputName,
		UnitSeq:     unit.Seq,
		StartOffset: unit.StartOffset,
		EndOffset:   unit.EndOffset,
		Slot:        unit.Slot,
		Digest:      unit.Digest,
	}
	markerValue, err := checkpoint.EncodeBisyncMarker(marker)
	if err != nil {
		return bisyncPipelineDispatch{}, err
	}
	checkpointName := ro.bisyncCheckpointName()
	recordKey := checkpoint.BisyncCommitRecordKey(checkpointName, unit.SlotTag, unit.Seq)
	if latestCheckpoint {
		recordKey = checkpoint.BisyncLatestCheckpointKey(checkpointName, unit.SlotTag)
	}
	record := &checkpoint.BisyncCommitRecord{
		Generation:  ro.bisyncGeneration.Load(),
		Key:         recordKey,
		RecordType:  "commit",
		Version:     config.Version,
		RunID:       runID,
		SyncerID:    ro.cfg.InputName,
		UnitSeq:     unit.Seq,
		StartOffset: unit.StartOffset,
		EndOffset:   unit.EndOffset,
		Slot:        unit.Slot,
		Digest:      unit.Digest,
		MTime:       time.Now().UnixNano(),
	}
	if latestCheckpoint {
		record.RecordType = "latest"
	}

	// Keep the marker first in the native business transaction so the
	// reverse parser can suppress every successful write, even on partial EXEC.
	if err := batcher.Put("set", []byte(checkpoint.BisyncMarkerKey(checkpointName, unit.SlotTag)), []byte(markerValue), []byte("px"), []byte(strconv.FormatInt(checkpoint.BisyncMarkerTTL.Milliseconds(), 10))); err != nil {
		return bisyncPipelineDispatch{}, fmt.Errorf("queue bisync marker failed: unitSeq(%d), slot(%d), offsets(%d,%d), cmds(%s), err(%w)", unit.Seq, unit.Slot, unit.StartOffset, unit.EndOffset, bisyncCommandSummary(unit.Commands), err)
	}
	for _, cmd := range unit.Commands {
		if err := batcher.Put(cmd.Cmd, bisyncArgsToInterfaces(cmd.Args)...); err != nil {
			return bisyncPipelineDispatch{}, fmt.Errorf("queue business command failed: unitSeq(%d), slot(%d), offsets(%d,%d), cmd(%s), unitCmds(%s), err(%w)", unit.Seq, unit.Slot, unit.StartOffset, unit.EndOffset, cmd.Cmd, bisyncTxnDebugSummary(unit.Commands), err)
		}
	}
	guardKey := record.Key
	if !latestCheckpoint {
		guardKey = checkpoint.BisyncGCFrontierKey(checkpointName, unit.SlotTag)
	}
	guard, err := newReplayGuard(guardKey, strconv.FormatInt(unit.Seq, 10), fmt.Sprintf("run=%s generation=%d seq=%d slot=%d offsets=%d..%d digest=%s", runID, record.Generation, unit.Seq, unit.Slot, unit.StartOffset, unit.EndOffset, unit.Digest))
	if err != nil {
		return bisyncPipelineDispatch{}, err
	}
	work := bisyncPipelineDispatch{unit: unit, record: record, queued: len(unit.Commands) + 1, guard: guard}
	prior := ro.bisyncLater[unit.Seq]
	if last := ro.bisyncLastBySlot[unit.Slot]; prior == nil && last > unit.Seq {
		return work, fmt.Errorf("%w: earlier unit %d would reorder slot %d before confirmed unit %d", checkpoint.ErrBisyncJournalGap, unit.Seq, unit.Slot, last)
	}
	if prior != nil && (prior.Slot != record.Slot || prior.Generation != record.Generation || prior.StartOffset != record.StartOffset || prior.EndOffset != record.EndOffset || prior.Digest != record.Digest || prior.RunID != record.RunID) {
		return work, fmt.Errorf("%w: replay disagrees with surviving journal %s", checkpoint.ErrBisyncJournalGap, prior.Key)
	}
	if err := guard.watch(batcher, 0); err != nil {
		return work, err
	}
	reserved, err := guard.reserve(metadata, record)
	if err != nil || !reserved {
		return work, err
	}
	if prior != nil {
		return work, fmt.Errorf("%w: journal disappeared before replay %s", checkpoint.ErrBisyncJournalGap, prior.Key)
	}
	sendOffsetGauge.Set(float64(unit.EndOffset), ro.cfg.InputName)
	sendSizeCounter.Add(float64(unit.byteSize()), ro.cfg.InputName)
	ro.sendCounterAdd(uint(len(unit.Commands)))
	if err := batcher.Dispatch(); err != nil {
		// Guarded clients already know the EXEC outcome here. Stop the
		// sending lane before a later same-slot command can overtake a failure.
		return work, guard.failed(metadata, nil, handleDirectError(err), len(unit.Commands), unit.Commands[0].Cmd, true)
	}
	work.batcher = batcher
	return work, nil
}

func (ro *RedisOutput) confirmBisyncUnit(metadata client.Redis, work bisyncPipelineDispatch) error {
	if work.batcher == nil {
		return nil
	} // Matching surviving journal after a gap.
	replies, err := work.batcher.Receive()
	if err == nil {
		err = ro.validateBisyncExecReplies(replies, work.queued)
	}
	if err == nil {
		exec := replies[len(replies)-1].([]interface{})
		marker, e := rediscommon.String(exec[0], nil)
		if e != nil || marker != "OK" {
			err = fmt.Errorf("invalid mirror marker reply %v", exec[0])
		}
	}
	if err != nil {
		return work.guard.failed(metadata, replies, err, len(work.unit.Commands), work.unit.Commands[0].Cmd, true)
	}
	keys := []string{work.record.Key}
	if work.record.RecordType == "commit" {
		keys = append(keys, checkpoint.BisyncCommitIndexKey(ro.bisyncCheckpointName(), work.unit.SlotTag))
	}
	return work.guard.finish(metadata, keys, work.unit.Seq, work.record.HashArgs()...)
}

func (ro *RedisOutput) execBisyncUnit(conn client.Redis, runID string, unit *bisyncReplayUnit, latest bool) (*checkpoint.BisyncCommitRecord, error) {
	work, err := ro.dispatchBisyncUnit(conn, conn, runID, unit, latest)
	if err == nil {
		err = ro.confirmBisyncUnit(conn, work)
	}
	return work.record, err
}

func (ro *RedisOutput) observeCommittedUnit(unit *bisyncReplayUnit) {
	ackOffsetGauge.Set(float64(unit.EndOffset), ro.cfg.InputName)
	delayNs := unit.syncDelayNs()
	if delayNs > 0 {
		label := unit.syncDelayHost()
		if label == "" {
			label = ro.cfg.InputName
		}
		syncDelayGauge.Set(float64(time.Now().UnixNano()-delayNs), label)
	}
}

func (ro *RedisOutput) sendBisyncSync(replayWait usync.WaitCloser, runID string, unitBuf chan *bisyncReplayUnit) error {
	// Sync 模式每个 replay unit 完整 Dispatch + Receive 后才发送下一个。
	conn, err := ro.NewRedisConn(replayWait.Context())
	if err != nil {
		return err
	}
	defer conn.Close()

	for {
		select {
		case unit, ok := <-unitBuf:
			if !ok {
				return nil
			}
			_, err := ro.execBisyncUnit(conn, runID, unit, true)
			if err != nil {
				bisyncTxnCommitCounter.Add(1, ro.cfg.InputName, "error")
				failCounter.Add(float64(len(unit.Commands)), ro.cfg.InputName)
				return fmt.Errorf("scheme1 sync commit failed: unitSeq(%d), slot(%d), offsets(%d,%d), cmds(%s), err(%w)", unit.Seq, unit.Slot, unit.StartOffset, unit.EndOffset, bisyncCommandSummary(unit.Commands), err)
			}
			bisyncTxnCommitCounter.Add(1, ro.cfg.InputName, "ok")
			batchSendCounter.Add(1, ro.cfg.InputName, "yes", "ok")
			succCounter.Add(float64(len(unit.Commands)), ro.cfg.InputName)
			ro.observeCommittedUnit(unit)
			ro.bisyncSeq.Store(unit.Seq)
			ro.bisyncOffset.Store(unit.EndOffset)
			bisyncFrontierSeqGauge.Set(float64(unit.Seq), ro.cfg.InputName)
			bisyncFrontierOffsetGauge.Set(float64(unit.EndOffset), ro.cfg.InputName)
		case <-replayWait.Done():
			return replayWait.Error()
		}
	}
}

func (ro *RedisOutput) sendBisyncPipeline(replayWait usync.WaitCloser, runID string, unitBuf chan *bisyncReplayUnit) error {
	// Pipeline 模式把 send 和 receive 拆开，但仍按发送顺序确认并推进 frontier。
	coordConn, err := ro.NewRedisConn(replayWait.Context())
	if err != nil {
		return err
	}
	defer coordConn.Close()
	coordinator := newBisyncFrontierCoordinator(
		coordConn,
		checkpoint.BisyncFrontierKey(ro.bisyncCheckpointName()),
		ro.bisyncCheckpointName(),
		ro.cfg.InputName,
		ro.bisyncSeq.Load(),
		ro.bisyncOffset.Load(),
		runID,
	)

	conn, err := ro.NewRedisConn(replayWait.Context())
	if err != nil {
		return err
	}
	defer conn.Close()

	windowSize := int(ro.cfg.BatchCmdCount)
	if windowSize < 1 {
		windowSize = 1
	}
	inflight := make(chan bisyncPipelineDispatch, windowSize)
	receiveDone := make(chan error, 1)
	receiverStopped := make(chan struct{})

	usync.SafeGo(func() {
		defer close(receiverStopped)
		err := ro.receiveBisyncPipeline(replayWait, coordinator, inflight)
		if err != nil {
			replayWait.Close(err)
		}
		receiveDone <- err
	}, func(i interface{}) {
		err := fmt.Errorf("panic: %v", i)
		replayWait.Close(err)
		receiveDone <- err
	})

	// Metadata responses must never consume a queued business EXEC reply.
	prepareConn, sendErr := ro.NewRedisConn(replayWait.Context())
	if sendErr == nil {
		defer prepareConn.Close()
		sendErr = ro.dispatchBisyncPipeline(replayWait, conn, prepareConn, runID, unitBuf, inflight, receiverStopped)
	}
	close(inflight)
	receiveErr := <-receiveDone
	if sendErr != nil {
		replayWait.Close(sendErr)
		return sendErr
	}
	if receiveErr != nil {
		replayWait.Close(receiveErr)
		return receiveErr
	}
	if err := coordinator.flush(); err != nil {
		replayWait.Close(err)
		return err
	}
	return replayWait.Error()
}

func (ro *RedisOutput) dispatchBisyncPipeline(replayWait usync.WaitCloser, conn, prepareConn client.Redis, runID string, unitBuf chan *bisyncReplayUnit, inflight chan<- bisyncPipelineDispatch, receiverStopped <-chan struct{}) error {
	for {
		select {
		case unit, ok := <-unitBuf:
			if !ok {
				return nil
			}
			dispatched, err := ro.dispatchBisyncUnit(conn, prepareConn, runID, unit, false)
			if err != nil {
				bisyncTxnCommitCounter.Add(1, ro.cfg.InputName, "error")
				failCounter.Add(float64(len(unit.Commands)), ro.cfg.InputName)
				return fmt.Errorf("scheme1 pipeline dispatch failed: unitSeq(%d), slot(%d), offsets(%d,%d), cmds(%s), err(%w)", unit.Seq, unit.Slot, unit.StartOffset, unit.EndOffset, bisyncCommandSummary(unit.Commands), err)
			}
			select {
			case inflight <- dispatched:
			case <-receiverStopped:
				return fmt.Errorf("pipeline receiver stopped before confirming %s", dispatched.guard.attempt)
			}
		case <-replayWait.Done():
			return replayWait.Error()
		}
	}
}

func (ro *RedisOutput) receiveBisyncPipeline(replayWait usync.WaitCloser, coordinator *bisyncFrontierCoordinator, inflight <-chan bisyncPipelineDispatch) error {
	frontierTicker := time.NewTicker(bisyncFrontierFlushInterval)
	defer frontierTicker.Stop()
	// Even after the first failure, consume all dispatched replies. A later
	// success still needs its journal, while the gap prevents frontier GC.
	var firstErr error
	failed := func(err error) {
		if firstErr == nil {
			firstErr = err
			replayWait.Close(err)
		}
	}

	for {
		select {
		case dispatched, ok := <-inflight:
			if !ok {
				return firstErr
			}
			unit := dispatched.unit
			if err := ro.confirmBisyncUnit(coordinator.conn, dispatched); err != nil {
				bisyncTxnCommitCounter.Add(1, ro.cfg.InputName, "error")
				failCounter.Add(float64(len(unit.Commands)), ro.cfg.InputName)
				failed(fmt.Errorf("confirm pipeline unit %d: %w", unit.Seq, err))
				continue
			}
			if err := coordinator.onCommitted(dispatched.record); err != nil {
				failed(err)
				continue
			}
			bisyncTxnCommitCounter.Add(1, ro.cfg.InputName, "ok")
			batchSendCounter.Add(1, ro.cfg.InputName, "yes", "ok")
			succCounter.Add(float64(len(unit.Commands)), ro.cfg.InputName)
			ro.observeCommittedUnit(unit)
			ro.bisyncSeq.Store(coordinator.frontier.UnitSeq)
			ro.bisyncOffset.Store(coordinator.frontier.Offset)
		case <-frontierTicker.C:
			if err := coordinator.flush(); err != nil {
				failed(err)
				continue
			}
		}
	}
}

func newBisyncFrontierCoordinator(conn client.Redis, key string, checkpointName string, inputName string, seq int64, offset int64, runID string) *bisyncFrontierCoordinator {
	return &bisyncFrontierCoordinator{
		conn:           conn,
		key:            key,
		checkpointName: checkpointName,
		logger:         log.WithLogger(config.LogModuleName(fmt.Sprintf("[BisyncFrontier(%s)] ", inputName))),
		inputName:      inputName,
		frontier: checkpoint.BisyncFrontierSnapshot{
			Version: config.Version,
			RunID:   runID,
			UnitSeq: seq,
			Offset:  offset,
			MTime:   time.Now().UnixNano(),
		},
		pending:   collections.NewCompactMap[int64, *checkpoint.BisyncCommitRecord](0, bisyncPendingCompactOptions),
		lastFlush: time.Now(),
	}
}

// onCommitted folds an asynchronously completed commit record into the
// contiguous bisync frontier. The frontier only moves when the new record
// closes the next expected sequence gap. It flushes the durable frontier and
// best-effort journal GC in batches, because every per-unit frontier update
// becomes extra AOF traffic on both sides of bisync.
func (fc *bisyncFrontierCoordinator) onCommitted(record *checkpoint.BisyncCommitRecord) error {
	// Pipeline workers can finish out of order, so keep every completed record
	// until the frontier can advance without leaving sequence holes behind.
	fc.pending.Set(record.UnitSeq, record)
	bisyncCommitBacklogGauge.Set(float64(fc.pending.Len()), fc.inputName)

	nextSeq := fc.frontier.UnitSeq + 1
	var advanced []*checkpoint.BisyncCommitRecord
	for {
		// Stop at the first missing sequence so the persisted frontier always
		// represents a fully replayable prefix of committed units.
		rec, ok := fc.pending.Get(nextSeq)
		if !ok {
			break
		}
		advanced = append(advanced, rec)
		fc.pending.Delete(nextSeq)
		fc.frontier.Generation = rec.Generation
		fc.frontier.RunID = rec.RunID
		fc.frontier.UnitSeq = rec.UnitSeq
		fc.frontier.Offset = rec.EndOffset
		fc.frontier.MTime = rec.MTime
		nextSeq++
	}

	if len(advanced) == 0 {
		// A gap still exists before this record, so there is nothing durable to
		// expose yet.
		return nil
	}
	fc.advanced = append(fc.advanced, advanced...)
	fc.pending.MaybeCompact()
	bisyncCommitBacklogGauge.Set(float64(fc.pending.Len()), fc.inputName)
	bisyncFrontierSeqGauge.Set(float64(fc.frontier.UnitSeq), fc.inputName)
	bisyncFrontierOffsetGauge.Set(float64(fc.frontier.Offset), fc.inputName)

	if len(fc.advanced) >= bisyncFrontierFlushUnitThreshold || time.Since(fc.lastFlush) >= bisyncFrontierFlushInterval {
		return fc.flush()
	}
	return nil
}

func (fc *bisyncFrontierCoordinator) flush() error {
	if len(fc.advanced) == 0 {
		return nil
	}

	// Persist the frontier before deleting journals so recovery can always
	// resume from the newest contiguous commit range.
	if err := checkpoint.SaveBisyncFrontierSnapshot(fc.conn, fc.key, &fc.frontier); err != nil {
		return err
	}

	advanced := fc.advanced
	fc.advanced = nil
	fc.lastFlush = time.Now()

	// GC is best effort, but every deleted journal must have a slot-local fence
	// in the same Redis transaction. If a slot failover loses the fence, it also
	// loses the deletion and recovery can still rebuild from the journal.
	deleted, err := checkpoint.SaveBisyncGCFrontierAndDeleteCommits(fc.conn, fc.checkpointName, &fc.frontier, advanced)
	if err != nil {
		fc.logger.Warnf("save bisync GC frontier and delete commits failed: frontierSeq(%d), deleted(%d), err(%v)", fc.frontier.UnitSeq, deleted, err)
	}
	if deleted > 0 {
		bisyncCommitGCCounter.Add(float64(deleted), fc.inputName)
	}
	return nil
}

func sendBisyncCommitResult(replayWait usync.WaitCloser, results chan<- bisyncCommitResult, result bisyncCommitResult) {
	select {
	case results <- result:
	case <-replayWait.Done():
	}
}

func (ro *RedisOutput) bisyncPipelineWorkerCount(ctx context.Context) int {
	// standalone 只有一个逻辑 slot，没有必要拆分出多条接收 lane。
	if !ro.cfg.Redis.IsCluster() {
		return 1
	}

	workers := ro.cfg.Parallelism
	if workers > 0 {
		if workers > 16384 {
			return 16384
		}
		return workers
	}

	if shards := ro.cfg.Redis.GetClusterShards(); len(shards) > 0 {
		workers = len(shards)
	}
	if workers <= 0 {
		conn, err := ro.NewRedisConn(ctx)
		if err != nil {
			ro.logger.Warnf("resolve bisync pipeline parallel from cluster failed, fallback to 1: err(%v)", err)
			return 1
		}
		shards, shardErr := redispkg.GetAllClusterShard(conn, ro.cfg.Redis.Version)
		closeErr := conn.Close()
		if shardErr != nil {
			ro.logger.Warnf("resolve bisync pipeline parallel from cluster failed, fallback to 1: err(%v)", shardErr)
			return 1
		}
		if closeErr != nil {
			ro.logger.Warnf("close redis after resolving bisync pipeline parallel failed: err(%v)", closeErr)
		}
		ro.cfg.Redis.SetClusterShards(shards)
		workers = len(shards)
	}
	if workers <= 0 {
		return 1
	}
	if workers > 16384 {
		workers = 16384
	}
	return workers
}

// sendBisyncParallel 负责以“同 slot 串行、跨 slot 并行”的方式回放 bisync unit，
// 并在提交完成后统一推进 frontier，兼顾回放吞吐和 checkpoint 连续性。
func (ro *RedisOutput) sendBisyncParallel(replayWait usync.WaitCloser, runID string, unitBuf chan *bisyncReplayUnit) (runErr error) {
	// `parallel` 模式把“按 slot 派发事务”和“统一推进 frontier”拆开：
	// 1. 同一个 slot 哈希到固定 lane 串行提交，避免为每个 slot 常驻一个 worker，
	//    也避免 standalone 模式下并发 Receive 同一个连接；
	// 2. 不同 slot 之间仍可并行，完成结果统一交给 frontier coordinator 顺序收敛。
	// 这里不复用 output.go 通用 AOF pipeline 的 batchTicker/shouldUpdateCP 语义：
	// bisync replay unit 已经是最小原子提交边界，checkpoint 也由 commit journal/frontier 驱动，而不是额外批量刷 offset。
	coordConn, err := ro.NewRedisConn(replayWait.Context())
	if err != nil {
		return err
	}
	defer coordConn.Close()

	// coordinator 单独持有连接，用来把乱序完成的提交结果收敛成连续 frontier，
	// 避免提交链路和 checkpoint 推进链路互相阻塞。
	coordinator := newBisyncFrontierCoordinator(
		coordConn,
		checkpoint.BisyncFrontierKey(ro.bisyncCheckpointName()),
		ro.bisyncCheckpointName(),
		ro.cfg.InputName,
		ro.bisyncSeq.Load(),
		ro.bisyncOffset.Load(),
		runID,
	)

	dispatchConn, err := ro.NewRedisConn(replayWait.Context())
	if err != nil {
		return err
	}
	defer dispatchConn.Close()

	// worker 缓冲沿用批量配置，让调度协程在出现轻微生产/消费抖动时仍能保持稳定背压。
	workerBufSize := int(ro.cfg.BatchCmdCount)
	if workerBufSize < 1 {
		workerBufSize = 1
	}
	workerCount := ro.bisyncPipelineWorkerCount(replayWait.Context())
	results := make(chan bisyncCommitResult, workerBufSize*2)
	laneWorkers := make([]chan *bisyncReplayUnit, 0, workerCount)
	var workerWG sync.WaitGroup
	closingResults := false

	// 所有提交结果统一经过这里处理，确保 frontier 推进、本地 checkpoint 更新和指标统计使用同一套成功语义。
	handleResult := func(result bisyncCommitResult) error {
		if result.err != nil {
			bisyncTxnCommitCounter.Add(1, ro.cfg.InputName, "error")
			if result.unit != nil {
				failCounter.Add(float64(len(result.unit.Commands)), ro.cfg.InputName)
			}
			return result.err
		}
		if err := coordinator.onCommitted(result.record); err != nil {
			return err
		}
		bisyncTxnCommitCounter.Add(1, ro.cfg.InputName, "ok")
		batchSendCounter.Add(1, ro.cfg.InputName, "yes", "ok")
		succCounter.Add(float64(len(result.unit.Commands)), ro.cfg.InputName)
		ro.observeCommittedUnit(result.unit)
		// 只有在 frontier 被确认推进后才刷新本地 seq/offset，
		// 这样恢复位点始终代表“已经连续可见”的提交进度，而不是单个 slot 的局部完成状态。
		ro.bisyncSeq.Store(coordinator.frontier.UnitSeq)
		ro.bisyncOffset.Store(coordinator.frontier.Offset)
		return nil
	}

	// startLaneWorker 为固定 lane 启动 worker。
	// 多个 slot 可以映射到同一个 lane，但同一个 slot 总会落到同一个 lane，
	// 因此仍能保证 per-slot 提交顺序，同时把 goroutine/连接数量稳定在受控范围内。
	startLaneWorker := func(workerConn client.Redis) chan *bisyncReplayUnit {
		unitCh := make(chan *bisyncReplayUnit, workerBufSize)
		laneWorkers = append(laneWorkers, unitCh)
		workerWG.Add(1)
		usync.SafeGo(func() {
			defer workerWG.Done()
			if workerConn != dispatchConn {
				defer workerConn.Close()
			}

			for {
				select {
				case unit, ok := <-unitCh:
					if !ok {
						return
					}

					record, err := ro.execBisyncUnit(workerConn, runID, unit, false)
					sendBisyncCommitResult(replayWait, results, bisyncCommitResult{unit: unit, record: record, err: err})
					if err != nil {
						return
					}
				case <-replayWait.Done():
					return
				}
			}
		}, func(i interface{}) {
			// 把 panic 转成普通错误回传，避免主调度循环静默挂起在等待已失效的 worker。
			sendBisyncCommitResult(replayWait, results, bisyncCommitResult{
				err: fmt.Errorf("panic: %v", i),
			})
		})
		return unitCh
	}

	// 第一个 lane 复用 dispatchConn，减少额外连接开销；
	// 其余 lane 独立建连，避免多个 worker 竞争同一连接的收发状态。
	for i := 0; i < workerCount; i++ {
		workerConn := dispatchConn
		if i > 0 {
			workerConn, err = ro.NewRedisConn(replayWait.Context())
			if err != nil {
				for _, worker := range laneWorkers {
					close(worker)
				}
				workerWG.Wait()
				return err
			}
		}
		startLaneWorker(workerConn)
	}

	// closeWorkers 只允许执行一次，避免重复关闭 channel；
	// 等所有 worker 退出后再关闭 results，确保已经在路上的提交结果不会丢失。
	closeWorkers := func() {
		if closingResults {
			return
		}
		closingResults = true
		for _, worker := range laneWorkers {
			close(worker)
		}
		go func() {
			workerWG.Wait()
			close(results)
		}()
	}
	defer func() {
		if runErr != nil {
			replayWait.Close(runErr)
		}
		closeWorkers()
		for range results {
		} // unblock workers with completed durable outcomes
	}()
	finishResults := func() error {
		if err := coordinator.flush(); err != nil {
			return err
		}
		return replayWait.Error()
	}
	frontierTicker := time.NewTicker(bisyncFrontierFlushInterval)
	defer frontierTicker.Stop()

	// dispatchUnit 在投递当前 unit 的同时持续消费 results，
	// 防止某个 worker 先完成后因为无人收结果而反向阻塞整个调度链路。
	dispatchUnit := func(unit *bisyncReplayUnit) error {
		worker := laneWorkers[int(unit.Slot)%len(laneWorkers)]

		for {
			select {
			case worker <- unit:
				return nil
			case result, ok := <-results:
				if !ok {
					return finishResults()
				}
				if err := handleResult(result); err != nil {
					return err
				}
			case <-frontierTicker.C:
				if err := coordinator.flush(); err != nil {
					return err
				}
			case <-replayWait.Done():
				return replayWait.Error()
			}
		}
	}

	for {
		select {
		case unit, ok := <-unitBuf:
			if !ok {
				unitBuf = nil
				// 输入结束并不代表处理完成；
				// 这里先关闭 worker 输入，再等待 results 被自然抽干，以保证已接收 unit 都有机会推进 frontier。
				closeWorkers()
				continue
			}
			if err := dispatchUnit(unit); err != nil {
				return err
			}
		case result, ok := <-results:
			if !ok {
				return finishResults()
			}
			if err := handleResult(result); err != nil {
				return err
			}
		case <-frontierTicker.C:
			if err := coordinator.flush(); err != nil {
				return err
			}
		case <-replayWait.Done():
			return replayWait.Error()
		}
	}
}

func (ro *RedisOutput) setBisyncLater(records map[int64]*checkpoint.BisyncCommitRecord) {
	ro.bisyncLater = records
	ro.bisyncLastBySlot = nil
	if len(records) > 0 {
		ro.bisyncLastBySlot = make(map[uint16]int64)
		for seq, r := range records {
			if seq > ro.bisyncLastBySlot[r.Slot] {
				ro.bisyncLastBySlot[r.Slot] = seq
			}
		}
	}
}

func (ro *RedisOutput) bisyncStartPoint(ctx context.Context, runIDs []string) (StartPoint, int64, bool, error) {
	// 启动恢复点分两种恢复面：
	// `sync` 直接读取每个 slot 的 latest；
	// `pipeline`/`parallel` 读取 frontier snapshot + commit journal，然后重建连续 frontier。
	var sp StartPoint
	cli, err := ro.NewRedisConn(ctx)
	if err != nil {
		return sp, 0, false, err
	}
	defer cli.Close()

	checkpointName := ro.bisyncCheckpointName()
	cpi, dbID, err := checkpoint.GetCheckpoint(cli, checkpointName, runIDs)
	if err != nil {
		return sp, 0, false, err
	}
	slots := ro.bisyncRecoverySlots()
	if ro.cfg.ReplayMode.UsesFrontier() {
		begin := time.Now()
		frontier, covered, later, err := checkpoint.LoadBisyncReplayFrontier(cli, checkpointName, slots, runIDs, cpi)
		bisyncFrontierRebuildGauge.Set(time.Since(begin).Seconds(), ro.cfg.InputName)
		if err != nil || frontier == nil {
			return sp, 0, false, err
		}
		ro.setBisyncLater(later)
		ro.bisyncGeneration.Store(frontier.Generation)
		sp = StartPoint{DbId: 0, RunId: frontier.RunID, Offset: frontier.Offset}
		if frontier.UnitSeq == 0 && cpi != nil {
			sp.DbId = dbID
		}
		ro.cleanupRecoveredBisyncCommitRecords(cli, checkpointName, frontier, covered)
		ro.logger.Infof("bisync startpoint: checkpoint(%s), generation(%d), seq(%d), start(%+v)", checkpointName, frontier.Generation, frontier.UnitSeq, sp)
		return sp, frontier.UnitSeq, true, nil
	}

	best, recordCount, err := checkpoint.LoadBisyncRecoveryLatest(cli, checkpointName, slots, runIDs, cpi)
	if err != nil {
		return sp, 0, false, err
	}
	ro.logger.Infof("bisync startpoint latest: mode(%s), checkpoint(%s), slots(%d), latestRecords(%d), runIDs(%v)", ro.cfg.ReplayMode, checkpointName, len(slots), recordCount, runIDs)
	useRoot, err := checkpoint.BisyncLatestUsesRoot(cpi, best, runIDs, true)
	if err != nil {
		return sp, 0, false, err
	}
	if useRoot {
		runID := cpi.BisyncRootRunID
		if runID == "" {
			runID = cpi.RunId
		}
		sp = StartPoint{DbId: dbID, RunId: runID, Offset: cpi.Offset}
		ro.bisyncGeneration.Store(cpi.BisyncGeneration)
		ro.logger.Infof("bisync startpoint latest root selected: checkpoint(%s), start(%+v)", checkpointName, sp)
		return sp, 0, true, nil
	}
	if best == nil {
		return sp, 0, false, nil
	}
	sp = StartPoint{DbId: 0, RunId: best.RunID, Offset: best.EndOffset}
	ro.bisyncGeneration.Store(best.Generation)
	ro.logger.Infof("bisync startpoint latest selected: mode(%s), checkpoint(%s), start(%+v), seq(%d), slot(%d)", ro.cfg.ReplayMode, checkpointName, sp, best.UnitSeq, best.Slot)
	return sp, best.UnitSeq, true, nil
}

func (ro *RedisOutput) cleanupRecoveredBisyncCommitRecords(cli client.Redis, checkpointName string, frontier *checkpoint.BisyncFrontierSnapshot, records []*checkpoint.BisyncCommitRecord) {
	if frontier == nil || frontier.UnitSeq <= 0 || len(records) == 0 {
		return
	}

	deleted, err := checkpoint.SaveBisyncGCFrontierAndDeleteCommits(cli, checkpointName, frontier, records)
	if err != nil {
		ro.logger.Warnf("save recovered bisync GC frontier and delete commits failed: checkpoint(%s), frontierSeq(%d), deleted(%d), err(%v)", checkpointName, frontier.UnitSeq, deleted, err)
	}
	if deleted > 0 {
		bisyncCommitGCCounter.Add(float64(deleted), ro.cfg.InputName)
	}
}

func (ro *RedisOutput) bisyncRecoverySlots() []uint16 {
	// 恢复阶段不能依赖当前 output shard 的 slot 视图；
	// cluster 下直接扫描全 16384 slot，确保 reshard / failover 后仍能命中旧 namespace。
	if !ro.cfg.Redis.IsCluster() {
		return []uint16{0}
	}
	slots := make([]uint16, 16384)
	for slot := range slots {
		slots[slot] = uint16(slot)
	}
	return slots
}
