package rdb

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestShardSnapshotRetainsPendingAndRepeatedWrites(t *testing.T) {
	// Redis 7.4.1 SAVE after one XREADGROUP and one XDEL. All four keys
	// share the same hash tag. Compare replay order per key across the RDB.
	f, err := os.Open("testdata/shard-7.4.1.rdb")
	require.NoError(t, err)
	defer f.Close()
	loader := NewLoader(f, WithTargetRedisVersion("7.4.1"))
	require.NoError(t, loader.Header())
	byKey := map[string][][]string{}
	for {
		e, err := loader.Next()
		require.NoError(t, err)
		if e == nil {
			break
		}
		if e.Type == RdbFlagAUX {
			continue
		}
		e.ObjectParser.ExecCmd(func(cmd string, args ...interface{}) error {
			row := []string{strings.ToUpper(cmd)}
			for _, arg := range args {
				if b, ok := arg.([]byte); ok {
					row = append(row, string(b))
				} else {
					row = append(row, fmt.Sprint(arg))
				}
			}
			byKey[string(e.Key)] = append(byKey[string(e.Key)], row)
			return nil
		})
	}
	require.NoError(t, loader.Footer())
	require.Len(t, byKey, 4)
	list := "events:{shard}"
	var pushes [][]string
	for _, v := range []string{"7", "-129", "-4097", "-32769", "2147483647", "-2147483649", "42", "42", "event"} {
		pushes = append(pushes, []string{"RPUSH", list, v})
	}
	require.Equal(t, pushes, byKey[list])
	hash := "balances:{shard}"
	require.ElementsMatch(t, [][]string{{"HSET", hash, "debit", "-32769"}, {"HSET", hash, "credit", "2147483647"}}, byKey[hash])
	z := "ranks:{shard}"
	require.Equal(t, [][]string{{"ZADD", z, "-129", "debit"}, {"ZADD", z, "4097", "credit"}}, byKey[z])
	stream := "stream:{shard}"
	rows := byKey[stream]
	require.Len(t, rows, 5)
	require.Equal(t, [][]string{{"XADD", stream, "1-0", "value", "dupe"}, {"XADD", stream, "3-0", "kind", "final"}, {"XSETID", stream, "3-0", "ENTRIESADDED", "3", "MAXDELETEDID", "2-0"}, {"XGROUP", "CREATE", stream, "readers", "1-0", "ENTRIESREAD", "1"}}, rows[:4])
	claim := rows[4]
	require.Len(t, claim, 12)
	require.Equal(t, []string{"XCLAIM", stream, "readers", "alice", "0", "1-0", "TIME"}, claim[:7])
	delivery, err := strconv.ParseInt(claim[7], 10, 64)
	require.NoError(t, err)
	require.Positive(t, delivery)
	require.Equal(t, []string{"RETRYCOUNT", "1", "JUSTID", "FORCE"}, claim[8:])
}
