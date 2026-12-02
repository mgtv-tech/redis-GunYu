package workloadtest_test

import (
	"testing"

	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/mgtv-tech/redis-GunYu/tests/internal/workload"
	"github.com/mgtv-tech/redis-GunYu/tests/internal/workloadtest"
)

// Exercise the shared transaction entry point against a target that commits
// SET/HINCRBY/RPUSH but loses the first EXEC response.
func TestSharedTransactionKeepsOneAppliedWriteAfterLostExec(t *testing.T) {
	workloadtest.CheckLostExecReply(t, func(c client.Redis) (error, int, int) {
		const key = "{orders}:sequence"
		retry, err := workload.ExecTransaction(c, key, 7)
		retries := 0
		if retry {
			retries++
			_, err = workload.ExecTransaction(c, key, 7)
		}
		confirmed := 0
		if err == nil {
			confirmed++
		}
		return err, confirmed, retries
	})
}
