package checkpoint

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/log"
	redispkg "github.com/mgtv-tech/redis-GunYu/pkg/redis"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
)

const (
	BisyncKeyPrefix        = "redis-gunyu-bisync"
	BisyncMarkerTTL        = 24 * time.Hour
	bisyncDeleteBatchSize  = 1024
	bisyncGCMaxInFlight    = 64
	bisyncFieldVersion     = "version"
	bisyncFieldRunID       = "run_id"
	bisyncFieldSyncer      = "syncer_id"
	bisyncFieldUnitSeq     = "unit_seq"
	bisyncFieldStart       = "start_offset"
	bisyncFieldEnd         = "end_offset"
	bisyncFieldSlot        = "slot"
	bisyncFieldDigest      = "digest"
	bisyncFieldMTime       = "mtime"
	bisyncFieldGeneration  = "bisync_generation"
	bisyncGenerationSuffix = "_bisync_generation"
	bisyncRootRunIDSuffix  = "_bisync_root_run_id"
)

var (
	ErrBisyncJournalGap  = errors.New("bisync journal gap")
	bisyncSlotTagCache   sync.Map
	bisyncSlotTagsOnce   sync.Once
	bisyncSlotTagsBySlot [redisClusterSlots]string
)

const redisClusterSlots = 16384

type BisyncMarker struct {
	// marker 放在事务开头，生命周期短，用于接收端快速识别“这是一笔 bisync 镜像事务”。
	RecordType  string `json:"record_type,omitempty"`
	Version     string `json:"version"`
	RunID       string `json:"run_id"`
	SyncerID    string `json:"syncer_id"`
	UnitSeq     int64  `json:"unit_seq"`
	StartOffset int64  `json:"start_offset"`
	EndOffset   int64  `json:"end_offset"`
	Slot        uint16 `json:"slot"`
	Digest      string `json:"digest"`
}

type BisyncCommitRecord struct {
	Generation int64 `json:"bisync_generation,omitempty"`
	// commit record 是恢复面的正式记录：
	// `sync` 模式写 latest，`pipeline`/`parallel` 模式写 journal(commit)。
	Key         string `json:"key,omitempty"`
	RecordType  string `json:"record_type"`
	Version     string `json:"version"`
	RunID       string `json:"run_id"`
	SyncerID    string `json:"syncer_id"`
	UnitSeq     int64  `json:"unit_seq"`
	StartOffset int64  `json:"start_offset"`
	EndOffset   int64  `json:"end_offset"`
	Slot        uint16 `json:"slot"`
	Digest      string `json:"digest"`
	MTime       int64  `json:"mtime"`
}

type BisyncFrontierSnapshot struct {
	Generation int64
	// frontier 是 `pipeline`/`parallel` 模式的 namespace 级连续提交前沿。
	// 它不是某个 slot 的局部状态，而是“当前已确认可恢复到哪里”的全局快照。
	Version string
	RunID   string
	UnitSeq int64
	Offset  int64
	MTime   int64
}

func (f *BisyncFrontierSnapshot) Clone() *BisyncFrontierSnapshot {
	return &BisyncFrontierSnapshot{
		Version:    f.Version,
		Generation: f.Generation,
		RunID:      f.RunID,
		UnitSeq:    f.UnitSeq,
		Offset:     f.Offset,
		MTime:      f.MTime,
	}
}

type BisyncMode string

const (
	BisyncModeSync     BisyncMode = "sync"
	BisyncModePipeline BisyncMode = "pipeline"
	BisyncModeParallel BisyncMode = "parallel"
)

type BisyncNamespaceSeed struct {
	Generation int64
	RunID      string
	RootRunID  string
	UnitSeq    int64
	Offset     int64
	MTime      int64
	Slot       uint16
}

const (
	bisyncNamespaceFieldMode  = "bisync_mode"
	bisyncNamespaceFieldMTime = "bisync_mode_mtime"
)

func BisyncModeFromReplayMode(mode config.ReplayMode) BisyncMode {
	switch mode {
	case config.ReplayModeParallel:
		return BisyncModeParallel
	case config.ReplayModePipeline:
		return BisyncModePipeline
	default:
		return BisyncModeSync
	}
}

func (mode BisyncMode) Valid() bool {
	switch mode {
	case BisyncModeSync, BisyncModePipeline, BisyncModeParallel:
		return true
	default:
		return false
	}
}

func (mode BisyncMode) UsesFrontier() bool {
	return mode == BisyncModePipeline || mode == BisyncModeParallel
}

func (mode BisyncMode) UsesLatest() bool {
	return mode == BisyncModeSync
}

func BisyncFrontierKey(checkpointName string) string {
	return fmt.Sprintf("%s:frontier", checkpointName)
}

func BisyncGCFrontierKey(checkpointName, slotTag string) string {
	return fmt.Sprintf("%s:%s:frontier:{%s}", BisyncKeyPrefix, checkpointName, slotTag)
}

func BisyncMarkerKey(checkpointName, slotTag string) string {
	return fmt.Sprintf("%s:%s:marker:{%s}", BisyncKeyPrefix, checkpointName, slotTag)
}

func BisyncCommitIndexKey(checkpointName, slotTag string) string {
	return fmt.Sprintf("%s:%s:index:{%s}", BisyncKeyPrefix, checkpointName, slotTag)
}

func BisyncLatestCheckpointKey(checkpointName, slotTag string) string {
	return fmt.Sprintf("%s:%s:latest:{%s}", BisyncKeyPrefix, checkpointName, slotTag)
}

func BisyncCommitRecordKey(checkpointName, slotTag string, unitSeq int64) string {
	return fmt.Sprintf("%s:%s:commit:{%s}:%020d", BisyncKeyPrefix, checkpointName, slotTag, unitSeq)
}

func BisyncRdbRecordKey(checkpointName, slotTag string, unitSeq int64) string {
	return fmt.Sprintf("%s:%s:rdb:{%s}:%020d", BisyncKeyPrefix, checkpointName, slotTag, unitSeq)
}

// ReplayPendingPrefix identifies durable, unconfirmed AOF work. It has no TTL.
const ReplayPendingPrefix = "replay_pending:"

func checkPendingFields(key string, fields map[string]string) error {
	for field, value := range fields {
		if strings.HasPrefix(field, ReplayPendingPrefix) {
			return fmt.Errorf("unconfirmed replay in %s field %s: %s", key, field, value)
		}
	}
	return nil
}

func BisyncSlotTag(slot uint16) string {
	// 生成一个 hash tag，使 "{tag}" 经过 Redis cluster hash 后必然命中指定 slot。
	// 结果会缓存，避免频繁重复搜索。
	if slot >= redisClusterSlots {
		panic(fmt.Sprintf("invalid redis cluster slot: %d", slot))
	}
	if tag, ok := bisyncSlotTagCache.Load(slot); ok {
		return tag.(string)
	}
	bisyncSlotTagsOnce.Do(initBisyncSlotTags)
	tag := bisyncSlotTagsBySlot[slot]
	bisyncSlotTagCache.Store(slot, tag)
	return tag
}

func initBisyncSlotTags() {
	remaining := redisClusterSlots
	for i := 0; remaining > 0; i++ {
		tag := fmt.Sprintf("slot-%x", i)
		slot := redispkg.KeyToSlot("{" + tag + "}")
		if bisyncSlotTagsBySlot[slot] != "" {
			continue
		}
		bisyncSlotTagsBySlot[slot] = tag
		bisyncSlotTagCache.Store(slot, tag)
		remaining--
	}
}

func IsBisyncMarkerKey(key string) bool {
	return strings.HasPrefix(key, BisyncKeyPrefix+":") && strings.Contains(key, ":marker:{")
}

func IsBisyncLatestKey(key string) bool {
	return strings.HasPrefix(key, BisyncKeyPrefix+":") && strings.Contains(key, ":latest:{")
}

func IsBisyncCommitKey(key string) bool {
	return strings.HasPrefix(key, BisyncKeyPrefix+":") && strings.Contains(key, ":commit:{")
}

func IsBisyncRdbRecordKey(key string) bool {
	return strings.HasPrefix(key, BisyncKeyPrefix+":") && strings.Contains(key, ":rdb:{")
}

func IsBisyncCommitIndexKey(key string) bool {
	return strings.HasPrefix(key, BisyncKeyPrefix+":") && strings.Contains(key, ":index:{")
}

func IsBisyncGCFrontierKey(key string) bool {
	return strings.HasPrefix(key, BisyncKeyPrefix+":") && strings.Contains(key, ":frontier:{")
}

func EncodeBisyncMarker(marker BisyncMarker) (string, error) {
	if marker.Version == "" {
		marker.Version = config.Version
	}
	buf, err := json.Marshal(marker)
	if err != nil {
		return "", err
	}
	return string(buf), nil
}

func DecodeBisyncMarker(raw string) (*BisyncMarker, error) {
	var marker BisyncMarker
	if err := json.Unmarshal([]byte(raw), &marker); err != nil {
		return nil, err
	}
	return &marker, nil
}

func EncodeBisyncCommitRecord(record BisyncCommitRecord) (string, error) {
	if record.Version == "" {
		record.Version = config.Version
	}
	if record.RecordType == "" {
		record.RecordType = "commit"
	}
	if record.MTime == 0 {
		record.MTime = time.Now().UnixNano()
	}
	buf, err := json.Marshal(record)
	if err != nil {
		return "", err
	}
	return string(buf), nil
}

func DecodeBisyncCommitRecord(raw string) (*BisyncCommitRecord, error) {
	var record BisyncCommitRecord
	if err := json.Unmarshal([]byte(raw), &record); err != nil {
		return nil, err
	}
	return &record, nil
}

func (record *BisyncCommitRecord) HashArgs() []interface{} {
	// latest / commit record 在 Redis 里统一落成 HSET 字段，便于增量更新和读取。
	mtime := record.MTime
	if mtime == 0 {
		mtime = time.Now().UnixNano()
	}
	version := record.Version
	if version == "" {
		version = config.Version
	}
	return []interface{}{
		bisyncFieldVersion, version,
		bisyncFieldRunID, record.RunID,
		bisyncFieldGeneration, strconv.FormatInt(record.Generation, 10),
		bisyncFieldSyncer, record.SyncerID,
		bisyncFieldUnitSeq, strconv.FormatInt(record.UnitSeq, 10),
		bisyncFieldStart, strconv.FormatInt(record.StartOffset, 10),
		bisyncFieldEnd, strconv.FormatInt(record.EndOffset, 10),
		bisyncFieldSlot, strconv.FormatInt(int64(record.Slot), 10),
		bisyncFieldDigest, record.Digest,
		bisyncFieldMTime, strconv.FormatInt(mtime, 10),
	}
}

func ParseBisyncCommitRecord(key string, reply interface{}) (*BisyncCommitRecord, error) {
	fields, err := common.StringMap(reply, nil)
	if err != nil {
		return nil, err
	}
	return ParseBisyncCommitRecordMap(key, fields)
}

func parseBisyncGeneration(raw string) (int64, error) {
	if raw == "" {
		return 0, nil // Existing metadata predates explicit RDB generations.
	}
	generation, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || generation < 0 {
		return 0, fmt.Errorf("invalid bisync generation %q", raw)
	}
	return generation, nil
}

func ParseBisyncCommitRecordMap(key string, fields map[string]string) (*BisyncCommitRecord, error) {
	unitSeq, err := strconv.ParseInt(fields[bisyncFieldUnitSeq], 10, 64)
	if err != nil {
		return nil, fmt.Errorf("parse unit seq: %w", err)
	}
	startOffset, err := strconv.ParseInt(fields[bisyncFieldStart], 10, 64)
	if err != nil {
		return nil, fmt.Errorf("parse start offset: %w", err)
	}
	endOffset, err := strconv.ParseInt(fields[bisyncFieldEnd], 10, 64)
	if err != nil {
		return nil, fmt.Errorf("parse end offset: %w", err)
	}
	slot, err := strconv.ParseUint(fields[bisyncFieldSlot], 10, 16)
	if err != nil {
		return nil, fmt.Errorf("parse slot: %w", err)
	}
	mtime, err := strconv.ParseInt(fields[bisyncFieldMTime], 10, 64)
	if err != nil {
		return nil, fmt.Errorf("parse mtime: %w", err)
	}

	recordType := "commit"
	if IsBisyncLatestKey(key) {
		// Sync 模式没有 journal，latest 本身就是最终恢复依据。
		recordType = "latest"
	}

	generation, err := parseBisyncGeneration(fields[bisyncFieldGeneration])
	if err != nil {
		return nil, err
	}
	return &BisyncCommitRecord{
		Generation:  generation,
		Key:         key,
		RecordType:  recordType,
		Version:     fields[bisyncFieldVersion],
		RunID:       fields[bisyncFieldRunID],
		SyncerID:    fields[bisyncFieldSyncer],
		UnitSeq:     unitSeq,
		StartOffset: startOffset,
		EndOffset:   endOffset,
		Slot:        uint16(slot),
		Digest:      fields[bisyncFieldDigest],
		MTime:       mtime,
	}, nil
}

func (frontier *BisyncFrontierSnapshot) HashArgs() []interface{} {
	// frontier 也用 HSET 落盘，保持和 commit record 一致的读写方式。
	mtime := frontier.MTime
	if mtime == 0 {
		mtime = time.Now().UnixNano()
	}
	version := frontier.Version
	if version == "" {
		version = config.Version
	}
	return []interface{}{
		bisyncFieldVersion, version,
		bisyncFieldRunID, frontier.RunID,
		bisyncFieldGeneration, strconv.FormatInt(frontier.Generation, 10),
		bisyncFieldUnitSeq, strconv.FormatInt(frontier.UnitSeq, 10),
		bisyncFieldEnd, strconv.FormatInt(frontier.Offset, 10),
		bisyncFieldMTime, strconv.FormatInt(mtime, 10),
	}
}

func ParseBisyncFrontier(reply interface{}) (*BisyncFrontierSnapshot, error) {
	fields, err := common.StringMap(reply, nil)
	if err != nil {
		return nil, err
	}
	return ParseBisyncFrontierMap(fields)
}

func ParseBisyncFrontierMap(fields map[string]string) (*BisyncFrontierSnapshot, error) {
	if len(fields) == 0 {
		return nil, nil
	}

	unitSeq, err := strconv.ParseInt(fields[bisyncFieldUnitSeq], 10, 64)
	if err != nil {
		return nil, fmt.Errorf("parse unit seq: %w", err)
	}
	offset, err := strconv.ParseInt(fields[bisyncFieldEnd], 10, 64)
	if err != nil {
		return nil, fmt.Errorf("parse offset: %w", err)
	}
	mtime, err := strconv.ParseInt(fields[bisyncFieldMTime], 10, 64)
	if err != nil {
		return nil, fmt.Errorf("parse mtime: %w", err)
	}
	generation, err := parseBisyncGeneration(fields[bisyncFieldGeneration])
	if err != nil {
		return nil, err
	}
	return &BisyncFrontierSnapshot{
		Generation: generation,
		Version:    fields[bisyncFieldVersion],
		RunID:      fields[bisyncFieldRunID],
		UnitSeq:    unitSeq,
		Offset:     offset,
		MTime:      mtime,
	}, nil
}

func SaveBisyncNamespaceMode(cli client.Redis, checkpointName string, mode BisyncMode) error {
	if !mode.Valid() {
		return fmt.Errorf("invalid bisync mode: %q", mode)
	}
	return redispkg.HSet(cli, checkpointName,
		bisyncNamespaceFieldMode, string(mode),
		bisyncNamespaceFieldMTime, strconv.FormatInt(time.Now().UnixNano(), 10),
	)
}

func LoadBisyncNamespaceMode(cli client.Redis, checkpointName string) (BisyncMode, bool, error) {
	reply, err := cli.Do("hget", checkpointName, bisyncNamespaceFieldMode)
	if err != nil {
		if errors.Is(err, common.ErrNil) {
			return "", false, nil
		}
		return "", false, err
	}
	mode, err := common.String(reply, nil)
	if err != nil {
		return "", false, err
	}
	bisyncMode := BisyncMode(mode)
	if !bisyncMode.Valid() {
		return "", false, fmt.Errorf("invalid bisync mode value %q in checkpoint %s", mode, checkpointName)
	}
	return bisyncMode, true, nil
}

func MatchBisyncRunID(runID string, runIDs []string) bool {
	for _, id := range runIDs {
		if id != "" && id == runID {
			return true
		}
	}
	return false
}

func NewBisyncNamespaceSeedFromRecord(record *BisyncCommitRecord) (*BisyncNamespaceSeed, error) {
	if record == nil {
		return nil, fmt.Errorf("nil bisync record")
	}
	mtime := record.MTime
	if mtime == 0 {
		mtime = time.Now().UnixNano()
	}
	return &BisyncNamespaceSeed{
		Generation: record.Generation,
		RunID:      record.RunID,
		RootRunID:  record.RunID,
		UnitSeq:    record.UnitSeq,
		Offset:     record.EndOffset,
		MTime:      mtime,
		Slot:       record.Slot,
	}, nil
}

func NewBisyncNamespaceSeedFromFrontier(frontier *BisyncFrontierSnapshot, slot uint16) (*BisyncNamespaceSeed, error) {
	if frontier == nil {
		return nil, fmt.Errorf("nil bisync frontier")
	}
	mtime := frontier.MTime
	if mtime == 0 {
		mtime = time.Now().UnixNano()
	}
	return &BisyncNamespaceSeed{
		Generation: frontier.Generation,
		RunID:      frontier.RunID,
		RootRunID:  frontier.RunID,
		UnitSeq:    frontier.UnitSeq,
		Offset:     frontier.Offset,
		MTime:      mtime,
		Slot:       slot,
	}, nil
}

func NewBisyncNamespaceSeedFromCheckpoint(cpi *CheckpointInfo, slot uint16) (*BisyncNamespaceSeed, error) {
	if cpi == nil {
		return nil, fmt.Errorf("nil checkpoint info")
	}
	mtime := cpi.Mtime
	if mtime == 0 {
		mtime = time.Now().UnixNano()
	}
	rootRunID := cpi.BisyncRootRunID
	if rootRunID == "" {
		rootRunID = cpi.RunId
	}
	return &BisyncNamespaceSeed{
		Generation: cpi.BisyncGeneration,
		RunID:      cpi.RunId,
		RootRunID:  rootRunID,
		UnitSeq:    0,
		Offset:     cpi.Offset,
		MTime:      mtime,
		Slot:       slot,
	}, nil
}

func (seed *BisyncNamespaceSeed) FrontierSnapshot() *BisyncFrontierSnapshot {
	if seed == nil {
		return nil
	}
	return &BisyncFrontierSnapshot{
		Version:    config.Version,
		RunID:      seed.RunID,
		Generation: seed.Generation,
		UnitSeq:    seed.UnitSeq,
		Offset:     seed.Offset,
		MTime:      seed.MTime,
	}
}

func (seed *BisyncNamespaceSeed) LatestRecord(checkpointName string) *BisyncCommitRecord {
	if seed == nil {
		return nil
	}
	slotTag := BisyncSlotTag(seed.Slot)
	return &BisyncCommitRecord{
		Key:         BisyncLatestCheckpointKey(checkpointName, slotTag),
		RecordType:  "latest",
		Version:     config.Version,
		RunID:       seed.RunID,
		Generation:  seed.Generation,
		UnitSeq:     seed.UnitSeq,
		StartOffset: seed.Offset,
		EndOffset:   seed.Offset,
		Slot:        seed.Slot,
		MTime:       seed.MTime,
	}
}

func RebuildBisyncFrontier(snapshot *BisyncFrontierSnapshot, records []*BisyncCommitRecord, runIDs ...string) (*BisyncFrontierSnapshot, error) {
	// A surviving journal can belong to a full RDB newer than every
	// surviving root/fence. Its generation proves a reset, not a completed
	// prefix: require the sequence to start at 1 before using its offsets.
	var generation int64
	hasBase := snapshot != nil
	if snapshot != nil {
		generation = snapshot.Generation
	}
	for _, record := range records {
		if record != nil && record.Generation > generation {
			generation = record.Generation
			snapshot = nil
			hasBase = false
		}
	}
	if len(records) == 0 {
		if snapshot == nil {
			return nil, nil
		}
		return snapshot.Clone(), nil
	}

	var rebuild *BisyncFrontierSnapshot
	if snapshot == nil {
		rebuild = &BisyncFrontierSnapshot{
			Generation: generation,
			Version:    config.Version,
		}
	} else {
		rebuild = snapshot.Clone()
	}

	if rebuild == nil {
		return nil, nil
	}

	// frontier rebuild 的目标不是“找最大 seq”，而是“从 snapshot 之后向前连续闭合”。
	// 只要中间有缺口，就必须停在缺口前，避免恢复到未完全提交的位置。

	seqMap := make(map[int64]*BisyncCommitRecord, len(records))
	minSeq := int64(0)
	for _, record := range records {
		if record == nil {
			continue
		}
		if record.UnitSeq <= 0 || record.Generation != generation {
			continue
		}
		// A full-RDB root can reset the sequence in the same namespace.
		// Never let a surviving journal from before that boundary participate
		// in the new sequence, even if its sequence or wall clock is greater.
		if generation == 0 && snapshot != nil && record.UnitSeq <= snapshot.UnitSeq &&
			(record.RunID == snapshot.RunID && record.EndOffset > snapshot.Offset || compareBisyncRunIDs(record.RunID, snapshot.RunID, runIDs) < 0) {
			return nil, fmt.Errorf("%w: legacy journal seq %d at %s/%d conflicts with frontier seq %d at %s/%d", ErrBisyncJournalGap, record.UnitSeq, record.RunID, record.EndOffset, snapshot.UnitSeq, snapshot.RunID, snapshot.Offset)
		}
		if snapshot != nil && bisyncRecordBeforeFrontier(record, snapshot, runIDs) {
			continue
		}
		if minSeq == 0 || record.UnitSeq < minSeq {
			minSeq = record.UnitSeq
		}
		existing, ok := seqMap[record.UnitSeq]
		if !ok || newerBisyncRecord(record, existing, runIDs) {
			seqMap[record.UnitSeq] = record
		}
	}
	if len(seqMap) == 0 && snapshot != nil {
		return rebuild, nil
	}

	if rebuild.UnitSeq == 0 {
		// 没有 snapshot 时，journal 至少要从 seq=1 起连续存在，否则说明恢复面天然有洞。
		// 已有同代次 RDB/迁移根基准时，若首笔乱序落盘的 journal StartOffset 严格大于根偏移，
		// 说明 seq=1 尚未提交，安全停留在根基准重放，与 UnitSeq>=1 时的缺口恢复语义一致。
		if minSeq != 1 {
			if !hasBase || seqMap[minSeq].StartOffset <= rebuild.Offset {
				return nil, fmt.Errorf("%w: min committed seq=%d", ErrBisyncJournalGap, minSeq)
			}
			return rebuild, nil
		}
	}

	nextSeq := rebuild.UnitSeq + 1
	for {
		record, ok := seqMap[nextSeq]
		if !ok {
			break
		}
		if bisyncRecordBeforeFrontier(record, rebuild, runIDs) {
			break
		}
		rebuild.RunID = record.RunID
		rebuild.UnitSeq = record.UnitSeq
		rebuild.Offset = record.EndOffset
		if record.MTime > rebuild.MTime {
			rebuild.MTime = record.MTime
		}
		nextSeq++
	}

	return rebuild, nil
}

func SaveBisyncFrontierSnapshot(cli client.Redis, key string, frontier *BisyncFrontierSnapshot) error {
	if frontier == nil {
		return nil
	}
	return redispkg.HSet(cli, key, frontier.HashArgs()...)
}

func LoadBisyncFrontierSnapshot(cli client.Redis, key string, runIDs []string) (*BisyncFrontierSnapshot, error) {
	reply, err := cli.Do("hgetall", key)
	if err != nil {
		if errors.Is(err, common.ErrNil) {
			return nil, nil
		}
		return nil, err
	}
	frontier, err := ParseBisyncFrontier(reply)
	if err != nil || frontier == nil {
		return frontier, err
	}
	if !MatchBisyncRunID(frontier.RunID, runIDs) {
		return nil, nil
	}
	return frontier, nil
}

// NewerBisyncFrontier compares durable contiguous positions, not journal units.
// Within one run ID offsets remain monotonic even when a full RDB resets the
// sequence. Across run IDs use the source's current/replid2 order when supplied;
// offsets from different histories must not be compared. Without that order,
// retain the legacy cross-run sequence comparison.
func NewerBisyncFrontier(a, b *BisyncFrontierSnapshot, runIDs ...string) *BisyncFrontierSnapshot {
	if a == nil {
		if b == nil {
			return nil
		}
		return b.Clone()
	}
	if b == nil {
		return a.Clone()
	}
	if a.Generation != b.Generation {
		if a.Generation > b.Generation {
			return a.Clone()
		}
		return b.Clone()
	}
	if a.RunID == b.RunID && a.Offset != b.Offset {
		if b.Offset > a.Offset {
			return b.Clone()
		}
		return a.Clone()
	}
	if order := compareBisyncRunIDs(a.RunID, b.RunID, runIDs); order != 0 {
		if order > 0 {
			return b.Clone()
		}
		return a.Clone()
	}
	if b.UnitSeq > a.UnitSeq || (b.UnitSeq == a.UnitSeq && b.MTime > a.MTime) {
		return b.Clone()
	}
	return a.Clone()
}

// CompareBisyncRunIDs orders source histories using runIDs ([current, replid2]).
// Negative means a is the newer source history. Unknown IDs are not ordered;
// callers loading persistent metadata must first filter with MatchBisyncRunID.
func CompareBisyncRunIDs(a, b string, runIDs []string) int {
	return compareBisyncRunIDs(a, b, runIDs)
}

// Negative means a is the newer source history. Unknown IDs are not ordered;
// callers loading persistent metadata must first filter with MatchBisyncRunID.
func compareBisyncRunIDs(a, b string, runIDs []string) int {
	if a == b {
		return 0
	}
	ai, bi := -1, -1
	for i, id := range runIDs {
		if id != "" && id == a && ai < 0 {
			ai = i
		}
		if id != "" && id == b && bi < 0 {
			bi = i
		}
	}
	if ai < 0 || bi < 0 {
		return 0
	}
	return ai - bi
}

func bisyncRecordBeforeFrontier(record *BisyncCommitRecord, frontier *BisyncFrontierSnapshot, runIDs []string) bool {
	if record.RunID == frontier.RunID {
		return record.EndOffset <= frontier.Offset
	}
	return compareBisyncRunIDs(record.RunID, frontier.RunID, runIDs) > 0
}

func newerBisyncRecord(a, b *BisyncCommitRecord, runIDs []string) bool {
	if a.RunID == b.RunID && a.EndOffset != b.EndOffset {
		return a.EndOffset > b.EndOffset
	}
	if order := compareBisyncRunIDs(a.RunID, b.RunID, runIDs); order != 0 {
		return order < 0
	}
	return a.MTime > b.MTime
}

// BisyncRecoveryBase applies the completed-RDB/migration root before journal
// loading, so an obsolete high sequence cannot hide new low-sequence commits.
// A root may have been renamed by UpdateCheckpoint on PSYNC: its run ID alone
// is not evidence of newer applied data. Keep the offset barrier requirement.
func BisyncRecoveryBase(snapshot *BisyncFrontierSnapshot, root *CheckpointInfo, runIDs []string) *BisyncFrontierSnapshot {
	if root == nil || root.Offset < 0 || !MatchBisyncRunID(root.RunId, runIDs) {
		return snapshot
	}
	origin := root.BisyncRootRunID
	if origin == "" {
		origin = root.RunId
	}
	if snapshot != nil {
		if snapshot.Generation > root.BisyncGeneration {
			return snapshot
		}
		if snapshot.Generation == root.BisyncGeneration {
			expiredRoot := !MatchBisyncRunID(origin, runIDs) && MatchBisyncRunID(snapshot.RunID, runIDs)
			if expiredRoot || root.Offset <= snapshot.Offset || compareBisyncRunIDs(origin, snapshot.RunID, runIDs) > 0 {
				return snapshot
			}
		}
	}
	return &BisyncFrontierSnapshot{Generation: root.BisyncGeneration, Version: root.Version, RunID: origin, Offset: root.Offset, MTime: root.Mtime}
}

// bisyncBoundaryRunID recovers the source history of seeds written by versions
// that stored the root's current alias in latest/frontier. A later PSYNC rename
// can leave that alias in replid2 while the root itself is keyed by the new ID.
// Keep an expired origin: the input must obtain a full sync in that case.
func bisyncBoundaryRunID(runID string, offset, generation int64, root *CheckpointInfo, runIDs []string) string {
	if root == nil || root.BisyncRootRunID == "" || root.Offset != offset || root.BisyncGeneration != generation {
		return runID
	}
	if runID == root.RunId || (root.RunId != root.BisyncRootRunID && len(runIDs) > 1 && runID == runIDs[1]) {
		return root.BisyncRootRunID
	}
	return runID
}

// LoadBisyncRecoveryFrontier reads the same durable evidence for restart and
// mode migration. Even a low index score may describe a newer RDB generation
// when the root and global frontier shards have rolled back independently.
func LoadBisyncRecoveryFrontier(cli client.Redis, name string, slots []uint16, ids []string, root *CheckpointInfo) (*BisyncFrontierSnapshot, []*BisyncCommitRecord, error) {
	f, covered, _, err := LoadBisyncReplayFrontier(cli, name, slots, ids, root)
	return f, covered, err
}

// LoadBisyncReplayFrontier also retains confirmed units beyond the first gap.
// Their identities must survive replay or a migration could apply them twice.
func LoadBisyncReplayFrontier(cli client.Redis, name string, slots []uint16, ids []string, root *CheckpointInfo) (*BisyncFrontierSnapshot, []*BisyncCommitRecord, map[int64]*BisyncCommitRecord, error) {
	global, err := LoadBisyncFrontierSnapshot(cli, BisyncFrontierKey(name), ids)
	if err != nil {
		return nil, nil, nil, err
	}
	if global != nil {
		global.RunID = bisyncBoundaryRunID(global.RunID, global.Offset, global.Generation, root, ids)
		if !MatchBisyncRunID(global.RunID, ids) {
			global = nil
		}
	}
	fence, _, err := loadBisyncGCFrontier(cli, name, slots, ids, root)
	if err != nil {
		return nil, nil, nil, err
	}
	snapshot := NewerBisyncFrontier(global, fence, ids...)
	base := BisyncRecoveryBase(snapshot, root, ids)
	records, err := loadBisyncCommitRecords(cli, name, slots, ids, 1, true)
	if err != nil {
		return nil, nil, nil, err
	}
	frontier, err := RebuildBisyncFrontier(base, records, ids...)
	if err != nil || frontier == nil {
		return frontier, nil, nil, err
	}
	// Legacy roots renamed by an older binary lack an origin. Only
	// ambiguous evidence in the selected generation can invalidate it.
	if frontier.Generation == 0 && root != nil && root.Offset >= 0 && root.BisyncRootRunID == "" {
		if snapshot != nil && compareBisyncRunIDs(root.RunId, snapshot.RunID, ids) < 0 && root.Offset <= snapshot.Offset {
			return nil, nil, nil, fmt.Errorf("%w: legacy root %s/%d may be a renamed root or a new full RDB before frontier %s/%d", ErrBisyncJournalGap, root.RunId, root.Offset, snapshot.RunID, snapshot.Offset)
		}
		if base != nil && base.UnitSeq == 0 {
			for _, r := range records {
				if r.EndOffset > base.Offset && compareBisyncRunIDs(r.RunID, base.RunID, ids) > 0 {
					return nil, nil, nil, fmt.Errorf("%w: ambiguous legacy RDB root %s/%d and journal %s/%d", ErrBisyncJournalGap, base.RunID, base.Offset, r.RunID, r.EndOffset)
				}
			}
		}
	}
	covered := records[:0]
	var later map[int64]*BisyncCommitRecord
	for _, r := range records {
		if r.Generation == frontier.Generation && r.UnitSeq <= frontier.UnitSeq && bisyncRecordBeforeFrontier(r, frontier, ids) {
			covered = append(covered, r)
		} else if r.Generation == frontier.Generation && r.UnitSeq > frontier.UnitSeq && !bisyncRecordBeforeFrontier(r, frontier, ids) {
			if later == nil {
				later = make(map[int64]*BisyncCommitRecord)
			}
			if later[r.UnitSeq] != nil {
				return nil, nil, nil, fmt.Errorf("%w: conflicting journals for sequence %d", ErrBisyncJournalGap, r.UnitSeq)
			}
			later[r.UnitSeq] = r
		}
	}
	return frontier, covered, later, nil
}

// LoadBisyncGCFrontier loads deterministic slot-local GC fences and returns
// the newest globally contiguous frontier that survived. Every fence is written
// in the same slot transaction that removes the journals it covers, so a
// surviving journal deletion always has a same-fault-domain recovery proof.
func LoadBisyncGCFrontier(cli client.Redis, checkpointName string, slots []uint16, runIDs []string) (*BisyncFrontierSnapshot, int, error) {
	return loadBisyncGCFrontier(cli, checkpointName, slots, runIDs, nil)
}

func loadBisyncGCFrontier(cli client.Redis, checkpointName string, slots []uint16, runIDs []string, root *CheckpointInfo) (*BisyncFrontierSnapshot, int, error) {
	slots = normalizeBisyncRecoverySlots(cli.RedisType(), slots)
	if len(slots) == 0 {
		return nil, 0, nil
	}

	keys := make([]string, 0, len(slots))
	for _, slot := range slots {
		keys = append(keys, BisyncGCFrontierKey(checkpointName, BisyncSlotTag(slot)))
	}
	maps, err := loadCheckpointHashes(cli, keys)
	if err != nil {
		return nil, 0, err
	}

	var best *BisyncFrontierSnapshot
	matched := 0
	for i, fields := range maps {
		if len(fields) == 0 {
			continue
		}
		if err := checkPendingFields(keys[i], fields); err != nil {
			return nil, 0, err
		}
		frontier, err := ParseBisyncFrontierMap(fields)
		if err != nil {
			return nil, 0, fmt.Errorf("parse bisync GC frontier %s: %w", keys[i], err)
		}
		if frontier == nil {
			continue
		}
		frontier.RunID = bisyncBoundaryRunID(frontier.RunID, frontier.Offset, frontier.Generation, root, runIDs)
		if !MatchBisyncRunID(frontier.RunID, runIDs) {
			continue
		}
		matched++
		best = NewerBisyncFrontier(best, frontier, runIDs...)
	}
	return best, matched, nil
}

// A Redis transaction continues after a command's execution-time error.
// redis.call stops this script on a failed HSET before any journal is removed.
// Bound each unpack so a large recovery batch fits the Lua stack.
const bisyncGCSlotScript = `
redis.call('HSET', KEYS[1], unpack(ARGV))
-- Redis 7+ can detect a denied ZREM before deleting any journals.
-- Earlier versions recover any surviving index members on startup.
if redis.acl_check_cmd and not redis.acl_check_cmd('ZREM', KEYS[2], KEYS[3]) then
    return redis.error_reply('NOPERM bisync GC requires ZREM on the commit index')
end
for first = 3, #KEYS, 1024 do
    local last = math.min(first + 1023, #KEYS)
    redis.call('DEL', unpack(KEYS, first, last))
    redis.call('ZREM', KEYS[2], unpack(KEYS, first, last))
end
return 1
`

// SaveBisyncGCFrontierAndDeleteCommits garbage-collects covered journals by
// slot. Within each slot, the recovery fence, commit deletion, and index
// deletion are one Redis transaction. Transactions in different slots are
// independent. Bounded Dispatch/Receive windows amortize network round trips
// without concurrent reads on a standalone connection. Always drain dispatched
// transactions, including after another slot fails.
func SaveBisyncGCFrontierAndDeleteCommits(cli client.Redis, checkpointName string, frontier *BisyncFrontierSnapshot, records []*BisyncCommitRecord) (int, error) {
	if frontier == nil || frontier.UnitSeq <= 0 || len(records) == 0 {
		return 0, nil
	}

	groups := make(map[uint16][]string)
	seen := make(map[string]struct{}, len(records))
	for _, record := range records {
		if record == nil || record.Key == "" || record.Generation != frontier.Generation || record.UnitSeq <= 0 || record.UnitSeq > frontier.UnitSeq || !IsBisyncCommitKey(record.Key) {
			continue
		}
		if _, ok := seen[record.Key]; ok {
			continue
		}
		seen[record.Key] = struct{}{}
		groups[record.Slot] = append(groups[record.Slot], record.Key)
	}

	window := bisyncGCWindow{cli: cli}
	for slot, keys := range groups {
		slotTag := BisyncSlotTag(slot)
		args := []interface{}{bisyncGCSlotScript, strconv.Itoa(2 + len(keys)),
			BisyncGCFrontierKey(checkpointName, slotTag), BisyncCommitIndexKey(checkpointName, slotTag)}
		for _, key := range keys {
			args = append(args, key)
		}
		args = append(args, frontier.HashArgs()...)
		window.dispatch(slot, len(keys), args)
	}
	window.drain()
	return window.deleted, errors.Join(window.errs...)
}

type pendingBisyncGC struct {
	txn   common.CmdBatcher
	slot  uint16
	count int
}

type bisyncGCWindow struct {
	cli     client.Redis
	pending []pendingBisyncGC
	deleted int
	errs    []error
}

func (w *bisyncGCWindow) dispatch(slot uint16, count int, args []interface{}) {
	txn := w.cli.NewTxnBatcher()
	if err := txn.Put("eval", args...); err != nil {
		w.errs = append(w.errs, fmt.Errorf("queue bisync GC for slot %d: %w", slot, err))
		return
	}
	if err := txn.Dispatch(); err != nil {
		w.errs = append(w.errs, fmt.Errorf("dispatch bisync GC transaction for slot %d: %w", slot, err))
		return
	}
	w.pending = append(w.pending, pendingBisyncGC{txn: txn, slot: slot, count: count})
	if len(w.pending) == bisyncGCMaxInFlight {
		w.drain()
	}
}

func (w *bisyncGCWindow) drain() {
	for _, gc := range w.pending {
		if _, err := gc.txn.Receive(); err != nil {
			w.errs = append(w.errs, fmt.Errorf("commit bisync GC transaction for slot %d: %w", gc.slot, err))
			continue
		}
		w.deleted += gc.count
	}
	w.pending = w.pending[:0]
}

func DeleteBisyncCommitKeys(cli client.Redis, keys []string) error {
	var errs []error
	batcher := cli.NewBatcher(false)
	flush := func() {
		if batcher == nil || batcher.Len() == 0 {
			return
		}
		if _, err := batcher.Exec(); err != nil {
			errs = append(errs, err)
		}
		batcher = cli.NewBatcher(false)
	}

	for _, key := range keys {
		if key == "" {
			continue
		}
		if err := batcher.Put("del", key); err != nil {
			errs = append(errs, err)
			continue
		}
		if batcher.Len() >= bisyncDeleteBatchSize {
			flush()
		}
	}
	flush()
	return errors.Join(errs...)
}

func loadCheckpointHashes(cli client.Redis, keys []string) ([]map[string]string, error) {
	if len(keys) == 0 {
		return nil, nil
	}

	batcher := cli.NewBatcher(false)
	for _, key := range keys {
		if err := batcher.Put("hgetall", key); err != nil {
			return nil, err
		}
	}

	replies, err := batcher.Exec()
	if err != nil {
		return nil, err
	}
	if len(replies) != len(keys) {
		return nil, fmt.Errorf("load checkpoint hashes: replies(%d) != keys(%d)", len(replies), len(keys))
	}

	ret := make([]map[string]string, len(replies))
	for i, reply := range replies {
		if reply == nil {
			continue
		}
		fields, err := common.StringMap(reply, nil)
		if err != nil {
			return nil, err
		}
		if len(fields) == 0 {
			continue
		}
		ret[i] = fields
	}
	return ret, nil
}

func normalizeBisyncRecoverySlots(redisType config.RedisType, slots []uint16) []uint16 {
	if len(slots) != 0 {
		return slots
	}
	if redisType != config.RedisTypeCluster {
		return []uint16{0}
	}
	allSlots := make([]uint16, 16384)
	for i := range allSlots {
		allSlots[i] = uint16(i)
	}
	return allSlots
}

func LoadBisyncLatestStartRecord(cli client.Redis, checkpointName string, slots []uint16, runIDs []string) (*BisyncCommitRecord, int, error) {
	return LoadBisyncRecoveryLatest(cli, checkpointName, slots, runIDs, nil)
}

// LoadBisyncRecoveryLatest resolves migrated aliases before selecting among
// slots. An expired alias must not outrank an independently committed record.
func LoadBisyncRecoveryLatest(cli client.Redis, checkpointName string, slots []uint16, runIDs []string, root *CheckpointInfo) (*BisyncCommitRecord, int, error) {
	slots = normalizeBisyncRecoverySlots(cli.RedisType(), slots)
	if len(slots) == 0 {
		return nil, 0, nil
	}

	keys := make([]string, 0, len(slots))
	for _, slot := range slots {
		keys = append(keys, BisyncLatestCheckpointKey(checkpointName, BisyncSlotTag(slot)))
	}
	if len(keys) == 0 {
		return nil, 0, nil
	}

	recordMaps, err := loadCheckpointHashes(cli, keys)
	if err != nil {
		return nil, 0, err
	}

	var best *BisyncCommitRecord
	recordCount := 0
	for i, fields := range recordMaps {
		if len(fields) == 0 {
			continue
		}
		key := keys[i]
		if err := checkPendingFields(key, fields); err != nil {
			return nil, 0, err
		}
		record, err := ParseBisyncCommitRecordMap(key, fields)
		if err != nil {
			return nil, 0, fmt.Errorf("parse bisync latest %s: %w", key, err)
		}
		// Seed records copy one boundary into both offset fields. Ordinary
		// writes describe a non-empty byte range and prove their own history.
		if record.StartOffset == record.EndOffset {
			record.RunID = bisyncBoundaryRunID(record.RunID, record.EndOffset, record.Generation, root, runIDs)
		}
		if !MatchBisyncRunID(record.RunID, runIDs) {
			continue
		}
		recordCount++
		if best == nil || record.Generation > best.Generation || record.Generation == best.Generation && newerBisyncRecord(record, best, runIDs) {
			best = record
		}
	}
	return best, recordCount, nil
}

// Mode migration accepts a root on its own when a generation or an explicit
// origin identifies its boundary. Restart may also use an unmarked legacy root.
func BisyncLatestUsesRoot(root *CheckpointInfo, latest *BisyncCommitRecord, ids []string, allowLegacyRootOnly bool) (bool, error) {
	if root == nil || root.Offset < 0 || !MatchBisyncRunID(root.RunId, ids) {
		return false, nil
	}
	if latest == nil {
		return root.BisyncGeneration > 0 || root.BisyncRootRunID != "" || allowLegacyRootOnly, nil
	}
	if root.BisyncGeneration != latest.Generation {
		return root.BisyncGeneration > latest.Generation, nil
	}
	origin := root.BisyncRootRunID
	if origin == "" {
		origin = root.RunId
	}
	if !MatchBisyncRunID(origin, ids) {
		// A latest on an active history supersedes an older history in the
		// same generation, even if the offsets compare in reverse.
		return false, nil
	}
	if root.BisyncGeneration == 0 && root.BisyncRootRunID == "" &&
		CompareBisyncRunIDs(root.RunId, latest.RunID, ids) < 0 && root.Offset <= latest.EndOffset {
		return false, fmt.Errorf("%w: legacy root %s/%d may be a renamed root or a new full RDB before latest %s/%d",
			ErrBisyncJournalGap, root.RunId, root.Offset, latest.RunID, latest.EndOffset)
	}
	if CompareBisyncRunIDs(origin, latest.RunID, ids) > 0 {
		return false, nil
	}
	return root.Offset > latest.EndOffset, nil
}

func LoadBisyncCommitRecords(cli client.Redis, checkpointName string, slots []uint16, runIDs []string, minSeq int64) ([]*BisyncCommitRecord, error) {
	return loadBisyncCommitRecords(cli, checkpointName, slots, runIDs, minSeq, false)
}

func loadBisyncCommitRecords(cli client.Redis, checkpointName string, slots []uint16, runIDs []string, minSeq int64, pruneMissing bool) ([]*BisyncCommitRecord, error) {
	// `pipeline`/`parallel` 恢复先从 index 找 journal key，再逐条取出 commit record。
	// minSeq 用来跳过 snapshot 之前已经被 frontier 吞并的历史记录。
	slots = normalizeBisyncRecoverySlots(cli.RedisType(), slots)
	if len(slots) == 0 {
		return nil, nil
	}

	recordKeys := make([]string, 0)
	indexKeys := make([]string, 0, len(slots))
	indexBatcher := cli.NewBatcher(false)
	for _, slot := range slots {
		indexKey := BisyncCommitIndexKey(checkpointName, BisyncSlotTag(slot))
		indexKeys = append(indexKeys, indexKey)
		if err := indexBatcher.Put("zrangebyscore", indexKey, strconv.FormatInt(minSeq, 10), "+inf"); err != nil {
			return nil, err
		}
	}

	indexReplies, err := indexBatcher.Exec()
	if err != nil {
		return nil, err
	}
	if len(indexReplies) != len(indexKeys) {
		return nil, fmt.Errorf("load bisync commit indexes: replies(%d) != keys(%d)", len(indexReplies), len(indexKeys))
	}

	indexEnds := make([]int, len(indexReplies))
	for i, indexReply := range indexReplies {
		if indexReply != nil {
			keys, err := common.Strings(indexReply, nil)
			if err != nil {
				return nil, err
			}
			recordKeys = append(recordKeys, keys...)
		}
		indexEnds[i] = len(recordKeys)
	}

	recordMaps, err := loadCheckpointHashes(cli, recordKeys)
	if err != nil {
		return nil, err
	}

	records := make([]*BisyncCommitRecord, 0, len(recordMaps))
	missing := make(map[uint16][]string)
	start := 0
	for i, end := range indexEnds {
		for pos := start; pos < end; pos++ {
			fields, key := recordMaps[pos], recordKeys[pos]
			if len(fields) == 0 {
				if pruneMissing {
					slot := slots[i]
					missing[slot] = append(missing[slot], key)
				}
				continue
			}
			record, err := ParseBisyncCommitRecordMap(key, fields)
			if err != nil {
				return nil, fmt.Errorf("parse bisync record %s: %w", key, err)
			}
			if MatchBisyncRunID(record.RunID, runIDs) {
				records = append(records, record)
			}
		}
		start = end
	}
	if len(missing) > 0 {
		pruneMissingBisyncCommitMembers(cli, checkpointName, missing)
	}
	return records, nil
}

// The journal hash and its index entry are created in one slot transaction.
// Check again inside the script so a journal recreated after HGETALL keeps its member.
const bisyncPruneMissingScript = `
local missing = {}
for i = 2, #KEYS do
    if redis.call('EXISTS', KEYS[i]) == 0 then
        missing[#missing + 1] = KEYS[i]
    end
end
if #missing == 0 then return 0 end
return redis.call('ZREM', KEYS[1], unpack(missing))
`

func pruneMissingBisyncCommitMembers(cli client.Redis, checkpointName string, missing map[uint16][]string) {
	window := bisyncGCWindow{cli: cli}
	for slot, keys := range missing {
		index := BisyncCommitIndexKey(checkpointName, BisyncSlotTag(slot))
		for len(keys) > 0 {
			n := len(keys)
			if n > bisyncDeleteBatchSize {
				n = bisyncDeleteBatchSize
			}
			args := []interface{}{bisyncPruneMissingScript, n + 1, index}
			for _, key := range keys[:n] {
				args = append(args, key)
			}
			window.dispatch(slot, 0, args)
			keys = keys[n:]
		}
	}
	window.drain()
	if len(window.errs) > 0 {
		log.Warnf("prune missing bisync journals from %s: %d failed batches, first error: %v", checkpointName, len(window.errs), window.errs[0])
	}
}
