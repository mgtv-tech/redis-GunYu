package workload

import (
	"errors"
	"fmt"

	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
)

// ExecTransaction returns true on a local queue failure, before any business
// commands have been dispatched. A transport error from Exec can follow commit.
func ExecTransaction(c client.Redis, keyBase string, seq int) (bool, error) {
	b := c.NewTxnBatcher()
	if err := b.Put("set", keyBase+":string", fmt.Sprintf("txn:%06d", seq)); err != nil {
		return true, err
	}
	if err := b.Put("hincrby", keyBase+":hash", "counter", "1"); err != nil {
		return true, err
	}
	if err := b.Put("rpush", keyBase+":list", fmt.Sprintf("txn-item:%06d", seq)); err != nil {
		return true, err
	}
	replies, err := b.Exec()
	if err != nil {
		var frame *common.TxnReplyError
		var rejected common.RedisError
		if errors.As(err, &frame) || errors.As(err, &rejected) {
			return false, err
		}
		return false, fmt.Errorf("EXEC outcome unknown: %w", err)
	}
	return false, common.CheckTxnRepliesError(replies, b.Len())
}
