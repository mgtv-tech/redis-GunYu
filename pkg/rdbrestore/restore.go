package rdbrestore

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/mgtv-tech/redis-GunYu/pkg/log"
	"github.com/mgtv-tech/redis-GunYu/pkg/rdb"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	"github.com/mgtv-tech/redis-GunYu/pkg/util"
)

var (
	ErrRestoreRdb = errors.New("restore rdb error")
)

type RdbReplay struct {
	Client          client.Redis
	RedisVersion    string
	EnableRestore   bool
	MaxProtoBulkLen int
	KeyExists       string
	KeyExistsLog    bool
	ReplaceHashTag  bool

	skipSplitObject bool
}

func (rr *RdbReplay) Replay(e *rdb.BinEntry) (err error) {
	if rr.ReplaceHashTag {
		e.Key = bytes.Replace(e.Key, []byte("{"), []byte(""), 1)
		e.Key = bytes.Replace(e.Key, []byte("}"), []byte(""), 1)
	}
	ot := e.ObjectParser.Type()
	if ot == rdb.RdbObjectFunction || ot == rdb.RdbObjectAux {
		return restoreOnce(rr.Client, e)
	}
	if err := e.CheckReplayVersion(rr.RedisVersion); err != nil {
		return err
	}

	restoreCmd := rr.EnableRestore
	if restoreCmd &&
		(!e.CanRestore() || e.ObjectParser.ValueDumpSize() > rr.MaxProtoBulkLen ||
			e.ObjectParser.IsSplited()) {
		restoreCmd = false
	}

	if !restoreCmd {
		return rr.replayCommands(e)
	}

	params := []interface{}{e.Key, remainingTTL(e.ExpireAt), e.DumpValue()}
	if util.VersionGE(rr.RedisVersion, "5", util.VersionMajor) {
		if e.IdleTime != 0 {
			params = append(params, "IDLETIME")
			params = append(params, e.IdleTime)
		}
		if e.Freq != 0 {
			params = append(params, "FREQ")
			params = append(params, e.Freq)
		}
	}
RESTORE:
	s, err := common.String(rr.Client.Do("restore", params...))
	if err != nil {
		/*The reply value of busykey in 2.8 kernel is "target key name is busy",
		  but in 4.0 kernel is "BUSYKEY Target key name already exists"*/
		if strings.Contains(err.Error(), "Target key name is busy") ||
			strings.Contains(err.Error(), "BUSYKEY Target key name already exists") {
			switch rr.KeyExists {
			case "replace":
				if rr.KeyExistsLog {
					log.Infof("replace key: %s", e.Key)
				}
				params = append(params, "REPLACE")
				goto RESTORE
			case "ignore":
				if rr.KeyExistsLog {
					log.Warnf("output key exist, ignore it : %s", e.Key)
				}
			case "error":
				return fmt.Errorf("output key exist, none : %s", e.Key)
			}
		} else if strings.Contains(err.Error(), "Bad data format") { // cluster.c:restoreCommand
			log.Warn(err, " try to restoreBigRdbEntry")
			// RESTORE rejected the dump before applying its TTL. Expanded
			// writes must apply the same key policy and expiry as direct replay.
			return rr.replayCommands(e)
		} else {
			return fmt.Errorf("restore command error : key(%s), error(%w)", e.Key, err)
		}
	} else if s != "OK" {
		return fmt.Errorf("restore command response is not OK : %s", s)
	}

	return nil
}

func remainingTTL(expireAt uint64) uint64 {
	if expireAt == 0 {
		return 0
	}
	now := uint64(time.Now().UnixMilli())
	if now >= expireAt {
		return 1
	}
	return expireAt - now
}

func (rr *RdbReplay) replayCommands(e *rdb.BinEntry) error {
	if e.ObjectParser.Type() == rdb.RdbObjectModule {
		return fmt.Errorf("rdb module object requires RESTORE replay for key %s", e.Key)
	}
	if e.FirstBin() {
		rr.skipSplitObject = false
		exist, err := common.Bool(rr.Client.Do("exists", e.Key))
		if err != nil {
			return err
		}
		if exist {
			switch rr.KeyExists {
			case "replace":
				if rr.KeyExistsLog {
					log.Infof("replace key: %s", e.Key)
				}
				_, err := common.Int64(rr.Client.Do("del", e.Key))
				if err != nil {
					return fmt.Errorf("del exist key error : key(%s), error(%w)", e.Key, err)
				}
			case "ignore":
				if rr.KeyExistsLog {
					log.Warnf("output key exist, ignore it : %s", e.Key)
				}
				// EXISTS is checked only on the first bin. Carry the decision
				// through all following bins or they will append to the old key.
				rr.skipSplitObject = e.ObjectParser.IsSplited()
				return nil
			case "error":
				return fmt.Errorf("output key exist : %s", e.Key)
			}
		}
	} else if rr.skipSplitObject {
		return nil
	}

	if err := restoreBigRdbEntry(rr.Client, e, rr.ReplaceHashTag); err != nil {
		return err
	}
	if e.ExpireAt != 0 {
		if _, err := common.Int64(rr.Client.Do("pexpire", e.Key, remainingTTL(e.ExpireAt))); err != nil {
			return fmt.Errorf("expire key error : key(%s), error(%w)", e.Key, err)
		}
	}
	return nil
}

func restoreOnce(cli client.Redis, e *rdb.BinEntry) (err error) {
	defer util.Xrecover(&err, ErrRestoreRdb)
	e.ObjectParser.ExecCmd(func(cmd string, args ...interface{}) error {
		_, err := cli.Do(cmd, args...)
		return err
	})
	return nil
}

func restoreBigRdbEntry(cli client.Redis, e *rdb.BinEntry, rewriteKey bool) (err error) {
	defer util.Xrecover(&err, ErrRestoreRdb)

	if e.ObjectParser == nil {
		return fmt.Errorf("parser is nil : key(%s)", e.Key)
	}

	count := 0
	e.ObjectParser.ExecCmd(func(cmd string, args ...interface{}) error {
		if rewriteKey {
			keyIndex := 0
			if strings.EqualFold(cmd, "XGROUP") {
				keyIndex = 1 // XGROUP CREATE key ...
			}
			args[keyIndex] = e.Key
		}
		err = cli.Send(cmd, args...)
		if err != nil {
			return err
		}
		count++
		if count == 100 {
			err = flushAndCheckReply(cli, count)
			if err != nil {
				return err
			}
			count = 0
		}
		return nil
	})
	return flushAndCheckReply(cli, count)
}

func flushAndCheckReply(cli client.Redis, count int) error {
	// Flush can fail after a partial write. Waiting for replies can hang or
	// hide that error, and replaying the batch could duplicate list entries.
	if err := cli.Flush(); err != nil {
		return fmt.Errorf("flush redis client: %w", err)
	}
	for j := 0; j < count; j++ {
		reply, err := cli.Receive()
		if err != nil {
			return fmt.Errorf("flush redis client error : %v", err)
		}
		if err := common.CheckReplyError(reply); err != nil {
			return fmt.Errorf("rdb command reply: %w", err)
		}
	}
	return nil
}
