package checkpoint

import (
	"errors"
	"fmt"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
)

type checkpointScanStub struct {
	*checkpointStubClient
	failCommand string
	readErr     error
}

func (c *checkpointScanStub) Do(cmd string, args ...interface{}) (interface{}, error) {
	if cmd == c.failCommand {
		return nil, c.readErr
	}
	switch cmd {
	case "info":
		if len(args) != 1 || args[0] != "keyspace" {
			return nil, fmt.Errorf("unexpected INFO args: %v", args)
		}
		return "# Keyspace\r\ndb0:keys=1,expires=0\r\ndb2:keys=1,expires=0\r\n", nil
	case "exists":
		if len(args) != 1 {
			return nil, fmt.Errorf("unexpected EXISTS args: %v", args)
		}
		key, ok := args[0].(string)
		if !ok {
			return nil, fmt.Errorf("unexpected EXISTS key type: %T", args[0])
		}
		if _, exists := c.hashes[c.selectedDB][key]; exists {
			return int64(1), nil
		}
		return int64(0), nil
	default:
		return c.checkpointStubClient.Do(cmd, args...)
	}
}

func TestOrdinaryCheckpointSelectsUsableCopy(t *testing.T) {
	const key = "test-cp"
	r1At100 := map[string]string{"r1_runid": "r1", "r1_offset": "100", "r1_mtime": "90"}
	injected := errors.New("injected checkpoint read failure")
	for _, tc := range []struct {
		name        string
		db0         map[string]string
		db2         map[string]string
		failCommand string
		wantID      string
		wantOffset  int64
		wantDB      int
		wantErr     error
	}{
		{
			name: "greater_offset_wins", db0: r1At100,
			db2:    map[string]string{"r1_runid": "r1", "r1_offset": "120", "r1_mtime": "10"},
			wantID: "r1", wantOffset: 120, wantDB: 2,
		},
		{
			name: "newer_mtime_breaks_offset_tie", db0: r1At100,
			db2:    map[string]string{"r1_runid": "r1", "r1_offset": "100", "r1_mtime": "10"},
			wantID: "r1", wantOffset: 100, wantDB: 0,
		},
		{
			name:   "missing_offset_falls_back_to_zero",
			db0:    map[string]string{"r1_runid": "r1"},
			db2:    map[string]string{"r0_runid": "r0", "r0_offset": "0"},
			wantID: "r0", wantOffset: 0, wantDB: 2,
		},
		{
			name:   "no_matching_run_id",
			db0:    map[string]string{"other_runid": "other", "other_offset": "100"},
			db2:    map[string]string{"other_runid": "other", "other_offset": "120"},
			wantID: "?", wantOffset: -1, wantDB: -1,
		},
		{
			name:    "invalid_offset_returns_read_error",
			db0:     map[string]string{"r1_runid": "r1", "r1_offset": "abc"},
			wantErr: strconv.ErrSyntax,
		},
		{name: "info_read_error", db0: r1At100, failCommand: "info", wantErr: injected},
		{name: "hgetall_read_error", db2: r1At100, failCommand: "hgetall", wantErr: injected},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cli := &checkpointScanStub{
				checkpointStubClient: newCheckpointStubClient(),
				failCommand:          tc.failCommand,
				readErr:              injected,
			}
			if tc.db0 != nil {
				cli.hashes[0] = map[string]map[string]string{key: tc.db0}
			}
			if tc.db2 != nil {
				cli.hashes[2] = map[string]map[string]string{key: tc.db2}
			}
			cp, db, err := GetCheckpoint(cli, key, []string{"r1", "r0"})
			t.Logf("DB0=%v DB2=%v injected command=%q, checkpoint=%+v db=%d err=%v", tc.db0, tc.db2, tc.failCommand, cp, db, err)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, cp)
			require.Equal(t, tc.wantID, cp.RunId)
			require.Equal(t, tc.wantOffset, cp.Offset)
			require.Equal(t, tc.wantDB, db)
		})
	}
}
