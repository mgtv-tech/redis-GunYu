package rdb

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestHashFieldExpiryMetadataAcrossBins(t *testing.T) {
	const fieldBase uint64 = 4102444800000
	const keyExpiry uint64 = fieldBase + 10000
	var body []byte
	body = append(body, RdbFlagExpiryMS)
	body = binary.LittleEndian.AppendUint64(body, keyExpiry)
	body = append(body, RdbTypeHashMetadata, 1, 'h')
	body = binary.LittleEndian.AppendUint64(body, fieldBase)
	body = append(body, 3,
		1, 1, 'a', 1, 'x', // earliest field has encoded delta 1
		0, 1, 'b', 1, 'y', // no field expiration
		5, 1, 'c', 1, 'z', // absolute expiration is fieldBase + 4
		RdbTypeString, 1, 'n', 1, 'v',
		RdbFlagEOF)

	limit := maxBinEntryBuffer
	maxBinEntryBuffer = 4
	t.Cleanup(func() { maxBinEntryBuffer = limit })
	loader := NewLoader(bytes.NewReader(buildRDBPayload(t, 12, body)))
	require.NoError(t, loader.Header())
	var commands []string
	for i := 0; i < 3; i++ {
		entry, err := loader.Next()
		require.NoError(t, err)
		require.Equal(t, "h", string(entry.Key))
		require.Equal(t, keyExpiry, entry.ExpireAt)
		require.Equal(t, i == 0, entry.FirstBin())
		require.True(t, entry.ObjectParser.IsSplited())
		entry.ObjectParser.ExecCmd(func(cmd string, args ...interface{}) error {
			var rendered []interface{}
			for _, arg := range args {
				if b, ok := arg.([]byte); ok {
					arg = string(b)
				}
				rendered = append(rendered, arg)
			}
			commands = append(commands, fmt.Sprintf("%s %v", cmd, rendered))
			return nil
		})
	}
	require.Equal(t, []string{
		"HSET [h a x]", "HPEXPIREAT [h 4102444800000 FIELDS 1 a]",
		"HSET [h b y]",
		"HSET [h c z]", "HPEXPIREAT [h 4102444800004 FIELDS 1 c]",
	}, commands)
	next, err := loader.Next()
	require.NoError(t, err)
	require.Equal(t, "n", string(next.Key))
	require.Zero(t, next.ExpireAt)
	next, err = loader.Next()
	require.NoError(t, err)
	require.Nil(t, next)
	require.NoError(t, loader.Footer())
}

func TestPackedHashReplaysFieldExpiryForBothSnapshotFormats(t *testing.T) {
	// Each listpack entry ends with its encoded length. The two triples carry
	// an absolute millisecond expiry and a persistent field, respectively.
	pack := []byte{0, 0, 0, 0, 6, 0, 0x81, 'a', 2, 0x81, 'x', 2, 0xf4}
	pack = binary.LittleEndian.AppendUint64(pack, 4102444800000)
	pack = append(pack, 9, 0x81, 'b', 2, 0x81, 'y', 2, 0, 1, 0xff)
	binary.LittleEndian.PutUint32(pack, uint32(len(pack)))
	for _, kind := range []byte{RdbTypeHashListpackExPreGA, RdbTypeHashListpackEx} {
		body := []byte{kind, 1, 'h'}
		if kind == RdbTypeHashListpackEx {
			body = binary.LittleEndian.AppendUint64(body, 4102444800000)
		}
		body = append(body, byte(len(pack)))
		body = append(body, pack...)
		body = append(body, RdbFlagEOF)
		loader := NewLoader(bytes.NewReader(buildRDBPayload(t, 12, body)))
		require.NoError(t, loader.Header())
		entry, err := loader.Next()
		require.NoError(t, err)
		var commands []string
		entry.ObjectParser.ExecCmd(func(cmd string, args ...interface{}) error {
			var words []string
			for _, arg := range args {
				if b, ok := arg.([]byte); ok {
					words = append(words, string(b))
				} else {
					words = append(words, fmt.Sprint(arg))
				}
			}
			commands = append(commands, fmt.Sprintf("%s %v", cmd, words))
			return nil
		})
		require.Equal(t, []string{"HSET [h a x]", "HPEXPIREAT [h 4102444800000 FIELDS 1 a]", "HSET [h b y]"}, commands)
		end, err := loader.Next()
		require.NoError(t, err)
		require.Nil(t, end)
		require.NoError(t, loader.Footer())
	}
}
