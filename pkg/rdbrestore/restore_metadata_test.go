package rdbrestore

import (
	"errors"
	"strings"
	"testing"

	"github.com/mgtv-tech/redis-GunYu/pkg/rdb"
	"github.com/stretchr/testify/require"
)

type replayRejection struct {
	*recordingReplayClient
	reject string
}

func (c replayRejection) Do(cmd string, args ...interface{}) (interface{}, error) {
	if strings.EqualFold(c.reject, cmd) {
		return nil, errors.New("target refused " + c.reject)
	}
	return c.recordingReplayClient.Do(cmd, args...)
}

func TestRestorePreservesMetadataAndReportsRefusedStage(t *testing.T) {
	for _, stage := range []string{"restore", "exists", "del", "pexpire", ""} {
		tc := newRecordingReplayClient(t)
		tc.firstRestoreErr = nil
		parser := &replayListParser{key: []byte("k"), dump: []byte("list")}
		e := &rdb.BinEntry{Key: []byte("{k}"), ObjectParser: parser, IdleTime: 13, Freq: 6, ExpireAt: 1}
		rr := RdbReplay{Client: replayRejection{tc, stage}, EnableRestore: stage == "" || stage == "restore", MaxProtoBulkLen: 999, RedisVersion: "7.4.1", KeyExists: "replace", ReplaceHashTag: true, KeyExistsLog: true}
		err := rr.Replay(e)
		require.Equal(t, []byte("k"), e.Key)
		if stage != "" {
			require.ErrorContains(t, err, "target refused "+stage)
			if stage != "pexpire" {
				require.Equal(t, []string{"old"}, tc.values)
			}
			continue
		}
		require.NoError(t, err)
		require.Equal(t, []string{"a", "b"}, tc.values)
		require.Equal(t, []interface{}{[]byte("k"), uint64(1), parser.dump, "IDLETIME", e.IdleTime, "FREQ", e.Freq}, tc.calls[0].args)
	}
}
