package syncer

import (
	"crypto/rand"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/checkpoint"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
)

// Keep offsets, sequences and generations as decimal strings: Lua numbers
// cannot distinguish adjacent replication offsets beyond 2^53.
const checkReservation = `
local function greater(a,b)
    return #a > #b or (#a == #b and a > b)
end
local pending = redis.call('HGET', KEYS[1], ARGV[1])
if pending then return redis.error_reply('unconfirmed replay: '..pending) end
`

const saveReservation = `
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
return 1`

const reserveOrdinary = checkReservation + `
local run, start = ARGV[3], ARGV[4]
local offset = redis.call('HGET', KEYS[1], run..'_offset')
local fence = redis.call('HGET', KEYS[1], 'replay_confirmed:'..run)
if fence and (not offset or offset == '-1' or greater(fence,offset)) then offset = fence end
if offset and offset ~= '-1' and (start == '-1' or greater(offset,start)) then
    return redis.error_reply('replay overlaps confirmed checkpoint '..offset)
end` + saveReservation

const reserveBisync = checkReservation + `
local kind, run, generation, seq, start, finish, digest = unpack(ARGV, 3)
local rec = redis.call('HMGET', KEYS[2], 'bisync_generation','unit_seq','start_offset','end_offset','run_id','digest')
local priorGeneration = rec[1] or '0'
if rec[2] and greater(priorGeneration, generation) then return redis.error_reply('newer replay generation') end
if rec[2] and priorGeneration == generation and not greater(seq, rec[2]) then
    if rec[2] == seq and rec[3] == start and rec[4] == finish and rec[5] == run and rec[6] == digest then return 0 end
    return redis.error_reply('conflicting committed replay unit')
end
if kind == 'commit' then
    local fence = redis.call('HMGET', KEYS[1], 'bisync_generation','unit_seq')
    if fence[2] and (greater(fence[1] or '0', generation) or
        ((fence[1] or '0') == generation and not greater(seq, fence[2]))) then
        return redis.error_reply('replay overlaps GC frontier')
    end
end` + saveReservation

// If publication fails partway the reservation remains discoverable. A
// successful publication and its reservation removal replicate together.
const finishReplay = `
if redis.call('HGET', KEYS[1], ARGV[1]) ~= ARGV[2] then
    return redis.error_reply('replay reservation changed')
end
if #KEYS > 1 then
    redis.call('HSET', KEYS[2], unpack(ARGV, 4))
    if #KEYS == 3 then redis.call('ZADD', KEYS[3], ARGV[3], KEYS[2]) end
end
return redis.call('HDEL', KEYS[1], ARGV[1])`

// All standalone DBs share one input reservation in DB 0. SELECT inside
// this metadata-only script keeps publication and release atomic across DBs.
const finishOrdinaryDB = `
if redis.call('HGET',KEYS[1],ARGV[1]) ~= ARGV[2] then return redis.error_reply('replay reservation changed') end
redis.call('SELECT',ARGV[3])
redis.call('HSET',KEYS[1],unpack(ARGV,6))
redis.call('SELECT',0)
redis.call('HSET',KEYS[1],'replay_confirmed:'..ARGV[4],ARGV[5])
return redis.call('HDEL',KEYS[1],ARGV[1])`

type replayGuard struct {
	key, field, attempt string
}

func newReplayGuard(key, field, description string) (replayGuard, error) {
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return replayGuard{}, err
	}
	return replayGuard{key, checkpoint.ReplayPendingPrefix + field, fmt.Sprintf("%s attempt=%x", description, nonce)}, nil
}

func (g replayGuard) watch(b common.CmdBatcher, db int) error {
	return (common.HashFieldWatch{Key: g.key, Field: g.field, Value: g.attempt, BusinessDB: db}).Bind(b)
}

func (g replayGuard) reserve(c client.Redis, record *checkpoint.BisyncCommitRecord) (bool, error) {
	n, err := common.Int(c.Do("eval", reserveBisync, 2, g.key, record.Key, g.field, g.attempt, record.RecordType, record.RunID, record.Generation, record.UnitSeq, record.StartOffset, record.EndOffset, record.Digest))
	if err != nil {
		return false, fmt.Errorf("reserve %s: %w", g.attempt, err)
	}
	if n != 0 && n != 1 {
		return false, fmt.Errorf("unexpected reservation reply %d", n)
	}
	return n == 1, nil
}

func (g replayGuard) finish(c client.Redis, keys []string, seq int64, fields ...interface{}) error {
	args := []interface{}{finishReplay, 1 + len(keys), g.key}
	for _, k := range keys {
		args = append(args, k)
	}
	args = append(args, g.field, g.attempt, seq)
	args = append(args, fields...)
	n, err := common.Int(c.Do("eval", args...))
	if err != nil {
		return fmt.Errorf("finalize %s: %w", g.attempt, err)
	}
	if n != 1 {
		return fmt.Errorf("missing reservation for %s", g.attempt)
	}
	return nil
}

// An EXECABORT proves nothing ran. For a completed EXEC only retry a single
// built-in increment rejected without side effects. Scripts can write then fail.
func (g replayGuard) failed(c client.Redis, replies []interface{}, err error, commands int, singleCmd string, marker bool) error {
	if errors.Is(err, common.ErrTxnNotExecuted) {
		// Only release our exact attempt. A replacement reservation belongs
		// to the other writer even when this batch certainly did not run.
		return errors.Join(err, g.finish(c, nil, 0))
	}
	var frame *common.TxnReplyError
	if errors.As(err, &frame) {
		replies = frame.Replies
	}
	queued := commands
	if marker {
		queued++
	}
	if len(replies) == queued+2 {
		multi, _ := common.String(replies[0], nil)
		last := replies[len(replies)-1]
		abort, ok := last.(error)
		safe := multi == "OK" && ok && strings.HasPrefix(abort.Error(), "EXECABORT ")
		if items, ok := last.([]interface{}); multi == "OK" && ok && len(items) == queued && commands == 1 && strings.EqualFold(singleCmd, "incrby") {
			businessErr, isErr := items[len(items)-1].(error)
			if isErr {
				msg := businessErr.Error()
				safe = msg == "ERR value is not an integer or out of range" || msg == "ERR increment or decrement would overflow" || strings.HasPrefix(msg, "WRONGTYPE ")
				for _, v := range replies[1 : len(replies)-1] {
					s, _ := common.String(v, nil)
					safe = safe && s == "QUEUED"
				}
			}
		}
		if safe {
			return errors.Join(err, g.finish(c, nil, 0))
		}
	}
	// Record per-command outcomes without copying keys, arguments or reply payloads.
	// The original intent still blocks recovery if the connection itself is gone.
	if len(replies) == queued+2 {
		if items, ok := replies[len(replies)-1].([]interface{}); ok && len(items) == queued {
			results := make([]string, 0, commands)
			from := 0
			if marker {
				from = 1
			}
			for _, item := range items[from:] {
				state := "ok"
				if common.CheckReplyError(item) != nil {
					state = "error"
				}
				results = append(results, state)
			}
			note := g.attempt + " replies=" + strings.Join(results, ",")
			const annotate = `if redis.call('HGET',KEYS[1],ARGV[1]) == ARGV[2] then return redis.call('HSET',KEYS[1],ARGV[1],ARGV[3]) end`
			_, detailErr := common.Int(c.Do("eval", annotate, 1, g.key, g.field, g.attempt, note))
			return fmt.Errorf("unconfirmed replay (%s), reconciliation required: %w", note, errors.Join(err, detailErr))
		}
	}
	return fmt.Errorf("unconfirmed replay (%s), reconciliation required: %w", g.attempt, err)
}

// Keep source SELECT in its original position in the native business transaction.
func confirmedOrdinaryBatch(conn client.Redis, cp checkpoint.CheckpointInfo, cmds []cmdExecution, currentDB int, start, end int64) (int, error) {
	db := currentDB
	bt := conn.NewTxnBatcher()
	if bt == nil {
		return db, fmt.Errorf("transaction batcher unavailable")
	}
	var business []bisyncAofCommand
	for _, cmd := range cmds {
		if cmd.Cmd == "select" {
			db = cmd.Db
		}
		if conn.RedisType() == config.RedisTypeCluster && (cmd.Cmd == "select" || cmd.Cmd == "ping") {
			continue
		}
		if err := bt.Put(cmd.Cmd, cmd.Args...); err != nil {
			return db, err
		}
		raw := bisyncAofCommand{Cmd: cmd.Cmd}
		for _, arg := range cmd.Args {
			raw.Args = append(raw.Args, arg.([]byte))
		}
		business = append(business, raw)
	}
	if end <= start {
		// The parser injects SELECT at the resume boundary on a new connection.
		if len(cmds) == 1 && cmds[0].Cmd == "select" {
			return db, redis.SelectDB(conn, uint32(db))
		}
		if len(cmds) == 0 || len(cmds) == 1 && cmds[0].Cmd == "ping" {
			return db, nil
		}
		return db, fmt.Errorf("ordinary replay offset %d does not follow %d", end, start)
	}
	guardKey := cp.Key
	if conn.RedisType() == config.RedisTypeCluster && bt.Len() > 0 {
		routed, ok := bt.(interface{ TransactionSlot() (uint16, bool) })
		if !ok {
			return db, errors.New("ordinary Redis Cluster transaction cannot verify its business slot")
		}
		slot, ok := routed.TransactionSlot()
		if !ok {
			return db, errors.New("ordinary Redis Cluster transaction has no business slot")
		}
		guardKey = checkpoint.OrdinarySlotCheckpoint(cp.Key, slot)
	}
	guard, err := newReplayGuard(guardKey, cp.RunId, fmt.Sprintf("run=%s db=%d offsets=%d..%d digest=%s", cp.RunId, db, start, end, bisyncDigest(business)))
	if err != nil {
		return db, err
	}
	if bt.Len() != 0 {
		if err := guard.watch(bt, currentDB); err != nil {
			return db, err
		}
	}
	if currentDB != 0 {
		if err = redis.SelectDB(conn, 0); err != nil {
			return db, err
		}
	}
	reserved, e := common.Int(conn.Do("eval", reserveOrdinary, 1, guardKey, guard.field, guard.attempt, cp.RunId, start))
	if e != nil {
		return db, fmt.Errorf("reserve %s: %w", guard.attempt, e)
	}
	if reserved != 1 {
		return db, fmt.Errorf("unexpected ordinary reservation reply %d", reserved)
	}
	if bt.Len() > 0 {
		replies, err := bt.Exec()
		if err == nil {
			err = common.CheckTxnRepliesError(replies, bt.Len())
		}
		if err != nil {
			// If SELECT itself failed we cannot know the connection's DB.
			if db != 0 || currentDB != 0 {
				if e := redis.SelectDB(conn, 0); e != nil {
					return db, errors.Join(err, e)
				}
			}
			return db, guard.failed(conn, replies, err, len(business), business[0].Cmd, false)
		}
	}
	fields := []interface{}{cp.RunIdKey(), cp.RunId, cp.VersionKey(), cp.Version, cp.OffsetKey(), end, cp.MTimeKey(), time.Now().UnixNano()}
	if conn.RedisType() != config.RedisTypeCluster {
		if db != 0 {
			if err = redis.SelectDB(conn, 0); err != nil {
				return db, err
			}
		}
		args := []interface{}{finishOrdinaryDB, 1, cp.Key, guard.field, guard.attempt, db, cp.RunId, end}
		n, e := common.Int(conn.Do("eval", append(args, fields...)...))
		if e != nil {
			return db, fmt.Errorf("publish %s: %w", guard.attempt, e)
		}
		if n != 1 {
			return db, fmt.Errorf("missing reservation for %s", guard.attempt)
		}
		if db != 0 {
			return db, redis.SelectDB(conn, uint32(db))
		}
		return db, nil
	}
	if err := guard.finish(conn, []string{guardKey}, 0, fields...); err != nil {
		return db, err
	}
	if guardKey != cp.Key {
		return db, redis.HSet(conn, cp.Key, fields...)
	}
	return db, nil
}
