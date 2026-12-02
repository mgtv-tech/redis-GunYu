package main

import (
	"bytes"
	"context"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

// Each mutation preserves the key, Redis type and collection size. A count
// comparison, or one that loses the association between fields and values,
// would certify corrupted data.
func TestCompareEqualCardinalityCorruption(t *testing.T) {
	const key = "qual:bookings"
	for _, tc := range []struct {
		name, command     string
		initial, modified []interface{}
		left, right       string
	}{
		{
			"hash_values_swapped", "HSET",
			[]interface{}{"alice", "paid", "bob", "open"}, []interface{}{"alice", "open", "bob", "paid"},
			`hash:"alice"="paid"|"bob"="open"`, `hash:"alice"="open"|"bob"="paid"`,
		},
		{
			"zset_scores_swapped", "ZADD",
			[]interface{}{2, "alice", 5, "bob"}, []interface{}{5, "alice", 2, "bob"},
			`zset:"alice"="2"|"bob"="5"`, `zset:"bob"="2"|"alice"="5"`,
		},
		{
			"stream_id_changed", "XADD",
			[]interface{}{"20-1", "op", "paid"}, []interface{}{"20-2", "op", "paid"},
			`stream:"20-1"["op"="paid"]`, `stream:"20-2"["op"="paid"]`,
		},
		{
			"stream_duplicate_field_changed", "XADD",
			[]interface{}{"20-1", "op", "opened", "op", "paid"}, []interface{}{"20-1", "op", "void", "op", "paid"},
			`stream:"20-1"["op"="opened","op"="paid"]`, `stream:"20-1"["op"="void","op"="paid"]`,
		},
		{
			"binary_list_boundary_shift", "RPUSH",
			[]interface{}{"a|b", "c\x00d"}, []interface{}{"a", "b|c\x00d"},
			`list:"a|b"|"c\x00d"`, `list:"a"|"b|c\x00d"`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			left, right := miniredis.RunT(t), miniredis.RunT(t)
			seed := func(s *miniredis.Miniredis, fields []interface{}) {
				t.Helper()
				client := redis.NewClient(&redis.Options{Addr: s.Addr()})
				defer client.Close()
				args := append([]interface{}{tc.command, key}, fields...)
				require.NoError(t, client.Do(ctx, args...).Err())
			}
			seed(left, tc.initial)
			seed(right, tc.initial)
			args := []string{
				"-left-type", "standalone", "-left-addrs", left.Addr(),
				"-right-type", "standalone", "-right-addrs", right.Addr(), "-pattern", key,
			}
			var out, stderr bytes.Buffer
			require.Equal(t, 0, run(args, &out, &stderr), stderr.String())
			require.Contains(t, out.String(), "keys=1")

			require.True(t, right.Del(key))
			seed(right, tc.modified)
			out.Reset()
			stderr.Reset()
			require.Equal(t, 1, run(args, &out, &stderr))
			require.Contains(t, stderr.String(), "value mismatch on key "+key+": left="+tc.left+" right="+tc.right)
			require.NotContains(t, out.String(), "compare ok")
		})
	}
}
