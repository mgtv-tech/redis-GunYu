package checkpoint

import (
	"errors"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/stretchr/testify/require"
)

type checkpointMutation struct {
	db      uint32
	command string
	key     string
}

type checkpointMutationStub struct {
	*checkpointScanStub
	mutations []checkpointMutation
	hdelErr   error
}

func newCheckpointMutationStub() *checkpointMutationStub {
	return &checkpointMutationStub{
		checkpointScanStub: &checkpointScanStub{checkpointStubClient: newCheckpointStubClient()},
	}
}

func (c *checkpointMutationStub) Do(cmd string, args ...interface{}) (interface{}, error) {
	if cmd == "eval" && args[0] == deleteUnchangedRoot {
		hash := c.hashes[c.selectedDB][args[2].(string)]
		if _, pending := hash[args[3].(string)]; pending {
			return int64(0), nil
		}
		fields := []interface{}{args[2]}
		for i := 4; i < len(args); i += 3 {
			field := args[i].(string)
			value, present := hash[field]
			if present != (args[i+1] == 1) || value != args[i+2] {
				return int64(0), nil
			}
			fields = append(fields, field)
		}
		return c.Do("hdel", fields...)
	}
	if cmd != "hset" && cmd != "hdel" {
		return c.checkpointScanStub.Do(cmd, args...)
	}
	if len(args) < 2 {
		return nil, fmt.Errorf("unexpected %s args: %v", cmd, args)
	}
	key, ok := args[0].(string)
	if !ok {
		return nil, fmt.Errorf("unexpected %s key type: %T", cmd, args[0])
	}
	c.mutations = append(c.mutations, checkpointMutation{db: c.selectedDB, command: cmd, key: key})
	if cmd == "hset" {
		converted := append([]interface{}(nil), args...)
		for i := 2; i < len(converted); i += 2 {
			if v, ok := converted[i].(int64); ok {
				converted[i] = strconv.FormatInt(v, 10)
			}
		}
		return c.checkpointScanStub.Do(cmd, converted...)
	}
	if c.hdelErr != nil {
		return nil, c.hdelErr
	}
	fields := make([]string, 0, len(args)-1)
	for _, arg := range args[1:] {
		field, ok := arg.(string)
		if !ok {
			return nil, fmt.Errorf("unexpected HDEL field type: %T", arg)
		}
		fields = append(fields, field)
	}
	hash := c.hashes[c.selectedDB][key]
	var deleted int64
	for _, field := range fields {
		if _, exists := hash[field]; exists {
			delete(hash, field)
			deleted++
		}
	}
	if len(hash) == 0 {
		delete(c.hashes[c.selectedDB], key)
	}
	return deleted, nil
}

func TestOrdinaryCheckpointGCLeavesNewestAndOtherRun(t *testing.T) {
	const key = "test-cp"
	start := time.Now()
	stale := strconv.FormatInt(start.Add(-48*time.Hour).UnixNano(), 10)
	fresh := strconv.FormatInt(start.UnixNano(), 10)
	injected := errors.New("injected HDEL failure")
	for _, tc := range []struct {
		name        string
		db2Mtime    string
		hdelErr     error
		wantDeleted int
	}{
		{name: "stale_copy_then_repeat", db2Mtime: stale, wantDeleted: 1},
		{name: "recent_copy_is_retained", db2Mtime: fresh},
		{name: "hdel_failure_leaves_copy", db2Mtime: stale, hdelErr: injected},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cli := newCheckpointMutationStub()
			cli.hdelErr = tc.hdelErr
			cli.hashes[0] = map[string]map[string]string{key: {
				"r1_runid": "r1", "r1_offset": "200", "r1_version": "1", "r1_mtime": stale,
			}}
			cli.hashes[2] = map[string]map[string]string{key: {
				"r1_runid": "r1", "r1_offset": "100", "r1_version": "1", "r1_mtime": tc.db2Mtime,
				"other_runid": "other", "other_offset": "42",
			}}
			copies, deleted, err := DelStaleCheckpoint(cli, key, "r1", 24*time.Hour, true)
			t.Logf("DB2 mtime=%s injected HDEL error=%v, copies=%d deleted=%d err=%v, writes=%+v DB0=%v DB2=%v",
				tc.db2Mtime, tc.hdelErr, copies, deleted, err, cli.mutations, cli.hashes[0][key], cli.hashes[2][key])
			if tc.hdelErr == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, tc.hdelErr)
			}
			require.Equal(t, 2, copies)
			require.Equal(t, tc.wantDeleted, deleted)
			require.Equal(t, map[string]string{
				"r1_runid": "r1", "r1_offset": "200", "r1_version": "1", "r1_mtime": stale,
			}, cli.hashes[0][key])
			if tc.wantDeleted == 0 {
				require.Equal(t, map[string]string{
					"r1_runid": "r1", "r1_offset": "100", "r1_version": "1", "r1_mtime": tc.db2Mtime,
					"other_runid": "other", "other_offset": "42",
				}, cli.hashes[2][key])
				if tc.hdelErr == nil {
					require.Empty(t, cli.mutations)
				} else {
					require.Equal(t, []checkpointMutation{{db: 2, command: "hdel", key: key}}, cli.mutations)
				}
				return
			}

			require.Equal(t, map[string]string{"other_runid": "other", "other_offset": "42"}, cli.hashes[2][key])
			copies, deleted, err = DelStaleCheckpoint(cli, key, "r1", 24*time.Hour, true)
			t.Logf("repeat cleanup: copies=%d deleted=%d err=%v, writes=%+v", copies, deleted, err, cli.mutations)
			require.NoError(t, err)
			require.Equal(t, 1, copies)
			require.Zero(t, deleted)
			require.Equal(t, []checkpointMutation{{db: 2, command: "hdel", key: key}}, cli.mutations)
			cp, db, err := GetCheckpoint(cli, key, []string{"r1"})
			require.NoError(t, err)
			require.NotNil(t, cp)
			require.Equal(t, "r1", cp.RunId)
			require.EqualValues(t, 200, cp.Offset)
			require.Equal(t, 0, db)
		})
	}
}

func TestOrdinarySetCheckpointRoundTripsZeroOffset(t *testing.T) {
	const key = "test-cp"
	cli := newCheckpointMutationStub()
	err := SetCheckpoint(cli, &CheckpointInfo{Key: key, RunId: "r1", Offset: 0, Version: "1"})
	t.Logf("SetCheckpoint(r1,0) err=%v, DB0=%v", err, cli.hashes[0][key])
	require.NoError(t, err)
	require.Equal(t, "0", cli.hashes[0][key]["r1_offset"])
	cp, db, err := GetCheckpoint(cli, key, []string{"r1"})
	require.NoError(t, err)
	require.NotNil(t, cp)
	require.Equal(t, "r1", cp.RunId)
	require.Zero(t, cp.Offset)
	require.Equal(t, "1", cp.Version)
	require.Positive(t, cp.Mtime)
	require.Equal(t, 0, db)
}

func TestOrdinaryUpdateCheckpointMovesRunIDAlias(t *testing.T) {
	const key = "test-cp"
	cli := newCheckpointMutationStub()
	cli.hashes[0] = map[string]map[string]string{
		config.CheckpointKeyHashKey: {"r0": key},
		key:                         {"r0_runid": "r0", "r0_offset": "120", "r0_version": "1", "r0_mtime": "10"},
	}
	cli.hashes[2] = map[string]map[string]string{
		key: {"r0_runid": "r0", "r0_offset": "110", "r0_version": "1", "r0_mtime": "10"},
	}
	ids := []string{"r1", "r0"}
	err := UpdateCheckpoint(cli, key, ids)
	t.Logf("UpdateCheckpoint(%v) err=%v, writes=%+v DB0=%v DB2=%v", ids, err, cli.mutations, cli.hashes[0], cli.hashes[2])
	require.NoError(t, err)
	require.Equal(t, map[string]string{"r1": key}, cli.hashes[0][config.CheckpointKeyHashKey])
	for _, db := range []uint32{0, 2} {
		for _, field := range []string{"r0_runid", "r0_offset", "r0_version", "r0_mtime"} {
			require.NotContains(t, cli.hashes[db][key], field, "DB%d", db)
		}
	}

	// The winning DB0 root and its new mapping must be written before
	// removing the old record and mapping.
	require.Len(t, cli.mutations, 5)
	rootWrite := cli.mutations[0]
	require.EqualValues(t, 0, rootWrite.db)
	require.Equal(t, "hset", rootWrite.command)
	require.Equal(t, key, rootWrite.key)
	require.Equal(t, checkpointMutation{db: 0, command: "hset", key: config.CheckpointKeyHashKey}, cli.mutations[1])
	require.ElementsMatch(t, []checkpointMutation{
		{db: 0, command: "hdel", key: key},
		{db: 2, command: "hdel", key: key},
	}, cli.mutations[2:4])
	require.Equal(t, checkpointMutation{db: 0, command: "hdel", key: config.CheckpointKeyHashKey}, cli.mutations[4])
	name, id, err := GetCheckpointHash(cli, ids)
	require.NoError(t, err)
	require.Equal(t, key, name)
	require.Equal(t, "r1", id)
	cp, db, err := GetCheckpoint(cli, name, ids)
	require.NoError(t, err)
	require.NotNil(t, cp)
	require.Equal(t, "r1", cp.RunId)
	require.EqualValues(t, 120, cp.Offset)
	require.Equal(t, int(rootWrite.db), db)
}
