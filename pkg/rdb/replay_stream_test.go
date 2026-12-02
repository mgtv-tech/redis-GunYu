package rdb

import (
	"bytes"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestReplayCommandsFromAdjacentSnapshotObjects(t *testing.T) {
	// Two repeated list entries must remain distinct non-idempotent writes.
	// The two hash fields use a zipmap with padding after the first value.
	zipmap := []byte{2, 1, 'f', 1, 2, 'v', 0, 0, 1, 'g', 2, 0, 'x', 0, 0xff}
	ziplist := []byte{17, 0, 0, 0, 13, 0, 0, 0, 2, 0, 0, 1, 'a', 3, 1, 'b', 0xff}
	var body bytes.Buffer
	entry := func(kind byte, key string, encoded []byte) {
		body.WriteByte(kind)
		writeRDBString(t, &body, key)
		body.Write(encoded)
	}
	entry(RdbTypeList, "list", []byte{2, 1, 'a', 1, 'a'})
	entry(RdbTypeListZiplist, "compact", append([]byte{byte(len(ziplist))}, ziplist...))
	entry(RdbTypeHashZipmap, "hash", append([]byte{byte(len(zipmap))}, zipmap...))
	entry(RdbTypeString, "next", []byte{2, 'o', 'k'})
	body.WriteByte(RdbFlagEOF)
	payload := buildRDBPayload(t, 8, body.Bytes())
	load := NewLoader(bytes.NewReader(payload))
	require.NoError(t, load.Header())
	var commands [][]string
	for {
		e, err := load.Next()
		require.NoError(t, err)
		if e == nil {
			break
		}
		e.ObjectParser.ExecCmd(func(cmd string, args ...interface{}) error {
			line := []string{strings.ToUpper(cmd)}
			for _, arg := range args {
				line = append(line, string(arg.([]byte)))
			}
			commands = append(commands, line)
			return nil
		})
	}
	require.NoError(t, load.Footer())
	require.Equal(t, [][]string{
		{"RPUSH", "list", "a"}, {"RPUSH", "list", "a"},
		{"RPUSH", "compact", "a"}, {"RPUSH", "compact", "b"},
		{"HSET", "hash", "f", "v"}, {"HSET", "hash", "g", "x\x00"},
		{"SET", "next", "ok"},
	}, commands)
}
