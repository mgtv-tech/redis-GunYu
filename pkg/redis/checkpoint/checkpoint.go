package checkpoint

import (
	"crypto/rand"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/log"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
)

const BisyncCheckpointKeyPrefix = config.CheckpointKey + "-bisync"

func SetCheckpointHash(cli client.Redis, runId string, cpName string) error {
	// config.CheckpointKeyHashKey must be stored in DB 0
	err := redis.SelectDB(cli, 0)
	if err != nil {
		return err
	}

	return redis.HSet(cli, config.CheckpointKeyHashKey, runId, cpName)
}

// GetCheckpointHash looks up the current run ID, then the optional previous ID.
// If neither has a mapping, it returns two empty strings and a nil error.
func GetCheckpointHash(cli client.Redis, runIds []string) (cpName string, runId string, err error) {
	if len(runIds) == 0 || runIds[0] == "" {
		return "", "", errors.New("get checkpoint hash: current run ID is empty")
	}
	err = redis.SelectDB(cli, 0)
	if err != nil {
		return
	}

	cpName, err = redis.HGet(cli, config.CheckpointKeyHashKey, runIds[0])
	if err != nil && !errors.Is(err, common.ErrNil) {
		return
	}
	runId = runIds[0]
	if len(cpName) == 0 && len(runIds) > 1 {
		runId = runIds[1]
		cpName, err = redis.HGet(cli, config.CheckpointKeyHashKey, runId)
	}
	if errors.Is(err, common.ErrNil) {
		return "", "", nil
	}
	return cpName, runId, err
}

func NewBisyncCheckpointName() (string, error) {
	buf := make([]byte, 12)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return fmt.Sprintf("%s:%x", BisyncCheckpointKeyPrefix, buf), nil
}

func ResolveOrCreateBisyncCheckpointName(cli client.Redis, runIds []string) (string, error) {
	if len(runIds) == 0 || runIds[0] == "" {
		return "", fmt.Errorf("resolve bisync checkpoint name: empty run id")
	}

	cpName, _, err := GetCheckpointHash(cli, runIds)
	if err != nil {
		return "", err
	}
	if cpName != "" {
		return cpName, nil
	}

	candidate, err := NewBisyncCheckpointName()
	if err != nil {
		return "", err
	}

	err = redis.SelectDB(cli, 0)
	if err != nil {
		return "", err
	}

	created, err := common.Bool(cli.Do("hsetnx", config.CheckpointKeyHashKey, runIds[0], candidate))
	if err != nil {
		return "", err
	}
	if created {
		return candidate, nil
	}

	cpName, err = redis.HGet(cli, config.CheckpointKeyHashKey, runIds[0])
	if err != nil {
		return "", err
	}
	if cpName == "" {
		return "", fmt.Errorf("resolve bisync checkpoint name: checkpoint hash empty for run id %s", runIds[0])
	}
	return cpName, nil
}

func DelCheckpointHash(cli client.Redis, runId string) error {
	err := redis.SelectDB(cli, 0)
	if err != nil {
		return err
	}
	err = redis.HDel(cli, config.CheckpointKeyHashKey, runId)
	if err != nil {
		return err
	}
	return cli.Flush()
}

// Standalone bisync writers reserve their unit in DB 0. Check both recovery
// families even for legacy namespaces whose mode marker has disappeared.
// KEYS ends with the two slot-0 hashes, each containing metadata for one slot.
const checkStandaloneBisyncPending = `
redis.call('SELECT', 0)
for i = #KEYS - 1, #KEYS do
    for _, field in ipairs(redis.call('HKEYS', KEYS[i])) do
        if string.find(field, '^` + ReplayPendingPrefix + `') then return 0 end
    end
end
`

// DelEmptyCheckpointHash removes an inactive alias only while its namespace has no live
// root. Standalone Redis can check all populated databases in one script.
func DelEmptyCheckpointHash(cli client.Redis, runID, namespace string) (bool, error) {
	if cli.RedisType() == config.RedisTypeCluster {
		// A slot-local acknowledgement can be published independently of both
		// the namespace root and the alias. No cross-slot atomic check exists.
		return false, nil
	}
	if err := redis.SelectDB(cli, 0); err != nil {
		return false, err
	}
	const remove = checkStandaloneBisyncPending + `if redis.call('HGET', KEYS[1], ARGV[1]) ~= KEYS[2] then return 0 end
local info = redis.call('INFO', 'keyspace')
local checkedDB0 = false
for line in string.gmatch(info, '[^\r\n]+') do
    if line ~= '# Keyspace' then
        local db = string.match(line, '^db(%d+):keys=%d+')
        if not db then return redis.error_reply('invalid INFO keyspace') end
        redis.call('SELECT', db)
        if db == '0' then checkedDB0 = true end
        local fields = redis.call('HMGET', KEYS[2], ARGV[2], ARGV[3], ARGV[4])
        local run, offset, pending = unpack(fields, 1, 3)
        local negative = offset and string.match(offset, '^%-0*[1-9]%d*$')
        if pending or ((run or offset) and not negative) then return 0 end
    end
end
if not checkedDB0 then return redis.error_reply('incomplete INFO keyspace') end
redis.call('SELECT', 0)
return redis.call('HDEL', KEYS[1], ARGV[1])`
	tag := BisyncSlotTag(0)
	n, err := common.Int64(cli.Do("eval", remove, 4, config.CheckpointKeyHashKey, namespace,
		BisyncLatestCheckpointKey(namespace, tag), BisyncGCFrontierKey(namespace, tag),
		runID, runID+CheckpointRunIdSuffix, runID+CheckpointOffsetSuffix, ReplayPendingPrefix+runID))
	return n > 0, err
}

func GetAllCheckpointHash(cli client.Redis) ([]string, error) {
	err := redis.SelectDB(cli, 0)
	if err != nil {
		return nil, err
	}
	cps, err := redis.HGetAll(cli, config.CheckpointKeyHashKey)
	if err == common.ErrNil {
		return nil, nil
	}
	return cps, err
}

func getDbMap(cli client.Redis) (map[int32]int64, error) {
	if cli.RedisType() == config.RedisTypeCluster {
		return map[int32]int64{0: 0}, nil
	}

	ret, err := common.String(cli.Do("info", "keyspace"))
	if err != nil {
		return nil, err
	}

	mp, err := redis.ParseKeyspace([]byte(ret))
	return mp, err
}

func GetCheckpoint(cli client.Redis, checkpointName string, runIds []string) (*CheckpointInfo, int, error) {
	cpi, recDb, _, err := getCheckpointWithMeta(cli, checkpointName, runIds)
	return cpi, recDb, err
}

type dbCheckpoint struct {
	db     int
	cpi    *CheckpointInfo
	fields map[string]string
}

func getCheckpointWithMeta(cli client.Redis, checkpointName string, runIds []string) (*CheckpointInfo, int, bool, error) {
	_, newest, bisync, err := scanCheckpoints(cli, checkpointName, runIds)
	if err != nil {
		return nil, 0, false, err
	}
	// Bisync business transactions and their journals use DB 0. The last
	// database in the keyspace map is arbitrary on standalone Redis.
	if bisync {
		if err := redis.SelectDB(cli, 0); err != nil {
			return nil, 0, false, err
		}
	}
	if !bisync && cli.RedisType() == config.RedisTypeCluster {
		cp, err := loadOrdinarySlotCheckpoints(cli, checkpointName, runIds, newest.cpi)
		return cp, 0, false, err
	}
	return newest.cpi, newest.db, bisync, nil
}

// Recovery and stale-copy GC must agree on the authoritative database, even
// when a completed RDB starts a newer generation at a smaller offset.
func scanCheckpoints(cli client.Redis, checkpointName string, runIds []string) ([]dbCheckpoint, dbCheckpoint, bool, error) {
	dbs, err := getDbMap(cli)
	if err != nil {
		return nil, dbCheckpoint{}, false, err
	}
	bisync := strings.HasPrefix(checkpointName, BisyncCheckpointKeyPrefix+":")
	entries := make([]dbCheckpoint, 0, len(dbs))
	for db := range dbs {
		entry, hasBisyncMode, err := fetchCheckpoint(runIds, cli, int(db), checkpointName)
		if err != nil {
			return nil, dbCheckpoint{}, false, err
		}
		bisync = bisync || hasBisyncMode
		if entry.cpi.RunId != "?" {
			entries = append(entries, entry)
		}
	}

	newest := dbCheckpoint{db: -1, cpi: &CheckpointInfo{
		Key: checkpointName, RunId: "?", Offset: -1, Version: config.Version,
	}}
	for _, entry := range entries {
		a, b := entry.cpi, newest.cpi
		newer := false
		switch {
		case a.Offset < 0 || b.Offset < 0:
			newer = a.Offset > b.Offset || (a.Offset == b.Offset && a.Mtime > b.Mtime)
		case bisync && a.BisyncGeneration != b.BisyncGeneration:
			newer = a.BisyncGeneration > b.BisyncGeneration
		case bisync && a.RunId != b.RunId:
			newer = compareBisyncRunIDs(a.RunId, b.RunId, runIds) < 0
		case a.Offset != b.Offset:
			newer = a.Offset > b.Offset
		case a.Mtime != b.Mtime:
			newer = a.Mtime > b.Mtime
		default:
			newer = entry.db < newest.db
		}
		if newer {
			newest = entry
		}
	}
	return entries, newest, bisync, nil
}

func fetchCheckpoint(runIds []string, cli client.Redis, db int, checkpointName string) (dbCheckpoint, bool, error) {
	err := redis.SelectDB(cli, uint32(db))
	if err != nil {
		return dbCheckpoint{}, false, err
	}

	cpi := &CheckpointInfo{
		Key:    checkpointName,
		RunId:  "?",
		Offset: -1,
	}

	entry := dbCheckpoint{db: db, cpi: cpi}
	if ok, err := common.Int64(cli.Do("exists", checkpointName)); err != nil || ok == 0 {
		return entry, false, err
	}

	reply, err := cli.Do("hgetall", checkpointName)
	if errors.Is(err, common.ErrNil) {
		return entry, false, nil
	}
	if err != nil {
		return dbCheckpoint{}, false, fmt.Errorf("hgetall checkpoint error : cp(%s), runId(%v), err(%w)", checkpointName, runIds, err)
	}
	fields, err := common.StringMap(reply, nil)
	if err != nil {
		return dbCheckpoint{}, false, err
	}
	entry.fields = fields
	for _, id := range runIds {
		if pending := fields[ReplayPendingPrefix+id]; pending != "" {
			return dbCheckpoint{}, false, fmt.Errorf("unconfirmed replay in DB %d checkpoint %s: %s", db, checkpointName, pending)
		}
	}
	hasBisyncMode := fields[bisyncNamespaceFieldMode] != ""
	for _, id := range runIds {
		if id == "" || fields[id+CheckpointRunIdSuffix] != id {
			continue
		}
		offset, hasOffset := fields[id+CheckpointOffsetSuffix]
		if !hasOffset && !hasBisyncMode && !strings.HasPrefix(checkpointName, BisyncCheckpointKeyPrefix+":") {
			// Ordinary non-transaction replay can persist runid/version
			// before its separate offset write reaches this database.
			continue
		}
		cpi.RunId = id
		cpi.Version = fields[id+CheckpointVersionSuffix]
		cpi.Offset, err = strconv.ParseInt(offset, 10, 64)
		if err != nil {
			return dbCheckpoint{}, false, fmt.Errorf("parse offset for checkpoint %s run ID %s: %w", checkpointName, id, err)
		}
		if raw := fields[id+CheckpointMtimeSuffix]; raw != "" {
			cpi.Mtime, err = strconv.ParseInt(raw, 10, 64)
			if err != nil {
				return dbCheckpoint{}, false, err
			}
		}
		cpi.BisyncRootRunID = fields[id+bisyncRootRunIDSuffix]
		cpi.BisyncGeneration, err = parseBisyncGeneration(fields[id+bisyncGenerationSuffix])
		if err != nil {
			return dbCheckpoint{}, false, err
		}
		break
	}
	return entry, hasBisyncMode, nil
}

// DelCheckpoint clears one run ID from all its recovery locations.
func DelCheckpoint(cli client.Redis, checkpointName, runID string) error {
	_, err := DelCheckpointHistory(cli, checkpointName, []string{runID})
	return err
}

func SetCheckpoint(cli client.Redis, cp *CheckpointInfo) error {
	kvs := []interface{}{cp.MTimeKey(), time.Now().UnixNano()}
	if cp.RunId != "" {
		kvs = append(kvs, cp.RunIdKey(), cp.RunId)
	}
	if cp.Version != "" {
		kvs = append(kvs, cp.VersionKey(), cp.Version)
	}

	if cp.BisyncRootRunID != "" {
		kvs = append(kvs, cp.RunId+bisyncRootRunIDSuffix, cp.BisyncRootRunID, cp.RunId+bisyncGenerationSuffix, cp.BisyncGeneration)
	}
	kvs = append(kvs, cp.OffsetKey(), strconv.FormatInt(cp.Offset, 10))

	return redis.HSet(cli, cp.Key, kvs...)
}

// UpdateCheckpoint
// update checkpoint name as localCheckpoint (checkpoint name changes with redis typology)
// update checkpoint run id as first element of ids
// @TODO update and create timestamp for GC
// it is not transactional
func UpdateCheckpoint(outCli client.Redis, localCheckpoint string, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	id1 := ids[0]

	// retry to get previous checkpoint name
	cpName, cpRunId, err := GetCheckpointHash(outCli, ids)
	if err != nil {
		return err
	}

	// update checkpoint name or runID
	if cpName != localCheckpoint || id1 != cpRunId {
		cpKv := &CheckpointInfo{
			RunId:   "?",
			Offset:  -1,
			Version: config.Version,
		}
		isBisync := strings.HasPrefix(localCheckpoint, BisyncCheckpointKeyPrefix+":")
		writeDB := 0
		if cpName != "" {
			var cpIsBisync bool
			var db int
			cpKv, db, cpIsBisync, err = getCheckpointWithMeta(outCli, cpName, ids)
			if err != nil {
				return err
			}
			if cpIsBisync && !isBisync && cpName != localCheckpoint {
				return migrateBisyncToOrdinary(outCli, cpName, localCheckpoint, cpRunId, ids, cpKv, db)
			}
			isBisync = isBisync || cpIsBisync
			if !isBisync && db >= 0 {
				writeDB = db
			}
		}

		oldId := cpKv.RunId
		// A PSYNC alias change copies the same applied data. Preserve the
		// original history even when renaming a pre-generation root.
		if isBisync && cpKv.BisyncRootRunID == "" && oldId != "?" && oldId != "" {
			cpKv.BisyncRootRunID = oldId
			if cpName == localCheckpoint && oldId == id1 && cpRunId != id1 {
				// A pre-generation binary may have copied the current root
				// before it could switch the mapping. The mapped predecessor
				// must confirm the same boundary before we assign its history.
				previous, _, err := GetCheckpoint(outCli, cpName, []string{cpRunId})
				if err != nil {
					return err
				}
				if previous.RunId != cpRunId || previous.Offset < 0 || previous.Offset != cpKv.Offset || previous.BisyncGeneration != cpKv.BisyncGeneration {
					return fmt.Errorf("%w: interrupted root rename: mapped %s at generation %d offset %d, current %s at generation %d offset %d",
						ErrBisyncJournalGap, cpRunId, previous.BisyncGeneration, previous.Offset, id1, cpKv.BisyncGeneration, cpKv.Offset)
				}
				cpKv.BisyncRootRunID = previous.BisyncRootRunID
				if cpKv.BisyncRootRunID == "" {
					cpKv.BisyncRootRunID = cpRunId
				}
			}
		}
		if err := redis.SelectDB(outCli, uint32(writeDB)); err != nil {
			return err
		}
		cpKv.Key = localCheckpoint
		cpKv.RunId = id1
		err = SetCheckpoint(outCli, cpKv)
		if err != nil {
			return err
		}
		err = SetCheckpointHash(outCli, id1, localCheckpoint) // runId : checkpointName
		if err != nil {
			return err
		}

		if cpName == localCheckpoint && oldId == id1 && cpRunId != id1 {
			// Retrying after the new root was written can already select id1.
			// Retire the prior alias, preserving the newly confirmed root.
			oldId = cpRunId
		}
		if len(oldId) > 0 && oldId != "?" && (cpName != localCheckpoint || oldId != id1) {
			// delete old checkpoint
			err = DelCheckpoint(outCli, cpName, oldId)
			if err != nil {
				return err
			}
			if oldId != id1 && oldId == cpRunId { // retire only the alias that selected this namespace
				err = DelCheckpointHash(outCli, oldId)
				if err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (cp *CheckpointInfo) removalFields() []string {
	return []string{cp.RunIdKey(), cp.OffsetKey(), cp.VersionKey(), cp.MTimeKey(),
		cp.RunId + bisyncRootRunIDSuffix, cp.RunId + bisyncGenerationSuffix}
}

// Compare the exact stored strings, including missing fields and offsets above
// Lua's integer precision. A new replay reservation also protects the root.
const deleteUnchangedRoot = `if redis.call('HEXISTS', KEYS[1], ARGV[1]) == 1 then return 0 end
local fields = {}
for i = 2, #ARGV, 3 do
    local value = redis.call('HGET', KEYS[1], ARGV[i])
    if ARGV[i+1] == '1' then
        if value ~= ARGV[i+2] then return 0 end
    elseif value then return 0 end
    fields[#fields+1] = ARGV[i]
end
return redis.call('HDEL', KEYS[1], unpack(fields))`

func (entry dbCheckpoint) deleteIfUnchanged(cli client.Redis, bisync bool) (bool, error) {
	cp := entry.cpi
	args := []interface{}{deleteUnchangedRoot, 1, cp.Key}
	if bisync && cli.RedisType() != config.RedisTypeCluster {
		const guarded = checkStandaloneBisyncPending + `redis.call('SELECT', table.remove(ARGV, 1))` + "\n" + deleteUnchangedRoot
		tag := BisyncSlotTag(0)
		args = []interface{}{guarded, 3, cp.Key, BisyncLatestCheckpointKey(cp.Key, tag), BisyncGCFrontierKey(cp.Key, tag), entry.db}
	}
	args = append(args, ReplayPendingPrefix+cp.RunId)
	for _, field := range cp.removalFields() {
		value, present := entry.fields[field]
		flag := 0
		if present {
			flag = 1
		}
		args = append(args, field, flag, value)
	}
	n, err := common.Int64(cli.Do("eval", args...))
	return n > 0, err
}

func DelStaleCheckpoint(cli client.Redis, checkpointName string, runId string, beforeNow time.Duration, exceptNewest bool) (int, int, error) {
	before := time.Now().Add(-beforeNow).UnixNano()
	entries, newest, bisync, err := scanCheckpoints(cli, checkpointName, []string{runId})
	if err != nil {
		return 0, 0, err
	}

	copies := entries[:0]
	for _, entry := range entries {
		if entry.cpi.Offset >= 0 {
			copies = append(copies, entry)
		}
	}
	deleted := 0
	for _, entry := range copies {
		cpi, db := entry.cpi, entry.db
		// Active bisync writers publish roots in DB 0. A completed RDB can
		// replace an older DB 0 copy between this scan and HDEL.
		keepActiveRoot := exceptNewest && (db == newest.db || bisync && db == 0)
		if keepActiveRoot || cpi.Mtime > before {
			continue
		}
		if err := redis.SelectDB(cli, uint32(db)); err != nil {
			return len(copies), deleted, fmt.Errorf("select db error : err(%w), db(%d)", err, db)
		}

		removed, err := entry.deleteIfUnchanged(cli, bisync)
		if err != nil {
			return len(copies), deleted, fmt.Errorf("GC DB%d checkpoint %s run ID %s: %w", db, checkpointName, runId, err)
		}
		if removed {
			deleted++
			log.Infof("deleted stale checkpoint: db(%d), checkpoint(%+v)", db, cpi)
		}
	}
	if !exceptNewest && !bisync && cli.RedisType() == config.RedisTypeCluster {
		total, removed, e := deleteOrdinarySlotCopies(cli, checkpointName, runId, before)
		return len(copies) + total, deleted + removed, e
	}
	return len(copies), deleted, nil
}
