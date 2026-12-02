package rdb

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestReloadEmitsEquivalentCommandsAcrossSnapshotEncodings(t *testing.T) {
	// A two-entry ziplist containing "m" and "2", reused as a list,
	// field/value pair or member/score pair according to the object type.
	zl := []byte{17, 0, 0, 0, 13, 0, 0, 0, 2, 0, 0, 1, 'm', 3, 1, '2', 0xff}
	packed := append([]byte{byte(len(zl))}, zl...)
	scored := []byte{1, 1, 'm'}
	var score [8]byte
	binary.LittleEndian.PutUint64(score[:], math.Float64bits(2.5))
	for _, tc := range []struct {
		name  string
		kind  byte
		value []byte
		rows  []string
	}{
		{"quicklist", RdbTypeQuicklist, append([]byte{1}, packed...), []string{"RPUSH k m", "RPUSH k 2"}},
		{"plain_quicklist_node", RdbTypeQuicklist2, []byte{1, 1, 1, 'm'}, []string{"RPUSH k m"}},
		{"hash_ziplist", RdbTypeHashZiplist, packed, []string{"HSET k m 2"}},
		{"zset_ziplist", RdbTypeZSetZiplist, packed, []string{"ZADD k 2 m"}},
		{"set", RdbTypeSet, []byte{2, 1, 'a', 1, 'b'}, []string{"SADD k a", "SADD k b"}},
		{"set_int16", RdbTypeSetIntset, []byte{10, 2, 0, 0, 0, 1, 0, 0, 0, 0xff, 0xff}, []string{"SADD k -1"}},
		{"set_int32", RdbTypeSetIntset, []byte{12, 4, 0, 0, 0, 1, 0, 0, 0, 0, 0, 1, 0}, []string{"SADD k 65536"}},
		{"set_int64", RdbTypeSetIntset, []byte{16, 8, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0}, []string{"SADD k 4294967296"}},
		{"zset_text_score", RdbTypeZSet, append(append([]byte{}, scored...), 3, '2', '.', '5'), []string{"ZADD k 2.5 m"}},
		{"zset_double_score", RdbTypeZSet2, append(append([]byte{}, scored...), score[:]...), []string{"ZADD k 2.5 m"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := new(bytes.Buffer)
			body.WriteByte(tc.kind)
			writeRDBString(t, body, "k")
			body.Write(tc.value)
			body.WriteByte(RdbFlagEOF)
			loader := NewLoader(bytes.NewReader(buildRDBPayload(t, 10, body.Bytes())))
			require.NoError(t, loader.Header())
			entry, err := loader.Next()
			require.NoError(t, err)
			require.NotNil(t, entry)
			var rows []string
			entry.ObjectParser.ExecCmd(func(cmd string, argv ...interface{}) error {
				args := []string{strings.ToUpper(cmd)}
				for _, v := range argv {
					if b, ok := v.([]byte); ok {
						args = append(args, string(b))
					} else {
						args = append(args, fmt.Sprint(v))
					}
				}
				rows = append(rows, strings.Join(args, " "))
				return nil
			})
			require.Equal(t, tc.rows, rows)
			entry, err = loader.Next()
			require.NoError(t, err)
			require.Nil(t, entry)
			require.NoError(t, loader.Footer())
		})
	}
}
