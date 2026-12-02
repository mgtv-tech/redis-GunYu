package syncer

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/mgtv-tech/redis-GunYu/config"
	pkgCommon "github.com/mgtv-tech/redis-GunYu/pkg/common"
	"github.com/mgtv-tech/redis-GunYu/pkg/digest"
	"github.com/mgtv-tech/redis-GunYu/pkg/rdb"
	redisclient "github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	usync "github.com/mgtv-tech/redis-GunYu/pkg/sync"
)

func TestSendCmdsBatchRejectsInjectedReplyError(t *testing.T) {
	ro := newReplyTestOutput()
	wait := usync.NewWaitCloser(nil)
	sendBuf := make(chan cmdExecution, 1)
	sendBuf <- cmdExecution{
		Cmd:    "set",
		Args:   []interface{}{[]byte("key"), []byte("value")},
		Offset: 1,
	}
	close(sendBuf)

	err := ro.sendCmdsBatch(wait, &fakeReplyRedis{
		batcher: &fakeReplyBatcher{
			execReplies: []interface{}{common.RedisError("ERR injected batch failure")},
		},
	}, "run-1", -1, sendBuf, false, false)
	if err == nil {
		t.Fatal("expected error")
	}
	if !strings.Contains(err.Error(), "reply[0]") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestSendCmdsBatchPipelineClosesWaitOnInjectedReplyError(t *testing.T) {
	ro := newReplyTestOutput()
	wait := usync.NewWaitCloser(nil)
	sendBuf := make(chan cmdExecution, 1)
	sendBuf <- cmdExecution{
		Cmd:    "set",
		Args:   []interface{}{[]byte("key"), []byte("value")},
		Offset: 1,
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- ro.sendCmdsBatch(wait, &fakeReplyRedis{
			batcher: &fakeReplyBatcher{
				receiveDelay: 10 * time.Millisecond,
				receiveReplies: []interface{}{
					[]interface{}{"OK", common.RedisError("ERR injected pipeline failure")},
				},
			},
		}, "run-1", -1, sendBuf, false, true)
	}()

	select {
	case <-wait.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for pipeline error")
	}

	if wait.Error() == nil {
		t.Fatal("expected replay wait error")
	}
	if !strings.Contains(wait.Error().Error(), "reply[0]") || !strings.Contains(wait.Error().Error(), "ERR injected pipeline failure") {
		t.Fatalf("unexpected wait error: %v", wait.Error())
	}

	select {
	case err := <-errCh:
		if err != nil && (!strings.Contains(err.Error(), "reply[0]") || !strings.Contains(err.Error(), "ERR injected pipeline failure")) {
			t.Fatalf("unexpected pipeline sender error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for pipeline sender exit")
	}
}

func TestRdbParseOptionsFailOnModuleAux(t *testing.T) {
	ro := NewRedisOutput(RedisOutputConfig{
		ModuleAuxPolicy: config.ModuleAuxPolicyFail,
	})

	l := rdb.NewLoader(bytes.NewReader(buildOutputTestRDBPayload(t, []byte{
		byte(rdb.RdbFlagModuleAux),
		0x01,
		0x00,
		byte(rdb.RdbFlagEOF),
	})), ro.rdbParseOptions()...)
	if err := l.Header(); err != nil {
		t.Fatalf("Header() failed: %v", err)
	}
	_, err := l.Next()
	if err == nil {
		t.Fatalf("expected module aux fail-fast error")
	}
}

func TestRdbParseOptionsSkipModuleAux(t *testing.T) {
	ro := NewRedisOutput(RedisOutputConfig{
		ModuleAuxPolicy: config.ModuleAuxPolicySkip,
	})

	l := rdb.NewLoader(bytes.NewReader(buildOutputTestRDBPayload(t, []byte{
		byte(rdb.RdbFlagModuleAux),
		0x01,
		0x00,
		byte(rdb.RdbFlagEOF),
	})), ro.rdbParseOptions()...)
	if err := l.Header(); err != nil {
		t.Fatalf("Header() failed: %v", err)
	}
	entry, err := l.Next()
	if err != nil {
		t.Fatalf("Next() failed with skip policy: %v", err)
	}
	if entry != nil {
		t.Fatalf("unexpected entry: %+v", entry)
	}
}

func TestRdbParseOptionsInvalidPolicyFailsSafe(t *testing.T) {
	ro := NewRedisOutput(RedisOutputConfig{
		ModuleAuxPolicy: "warn",
	})

	if ro.cfg.ModuleAuxPolicy != config.ModuleAuxPolicyFail {
		t.Fatalf("unexpected normalized module aux policy: %s", ro.cfg.ModuleAuxPolicy)
	}
}

func buildOutputTestRDBPayload(t *testing.T, body []byte) []byte {
	t.Helper()

	var payload bytes.Buffer
	if _, err := payload.WriteString("REDIS0013"); err != nil {
		t.Fatalf("write header failed: %v", err)
	}
	if _, err := payload.Write(body); err != nil {
		t.Fatalf("write body failed: %v", err)
	}

	crc := digest.New()
	if _, err := crc.Write(payload.Bytes()); err != nil {
		t.Fatalf("checksum write failed: %v", err)
	}

	var out bytes.Buffer
	if _, err := out.Write(payload.Bytes()); err != nil {
		t.Fatalf("copy payload failed: %v", err)
	}
	if err := binary.Write(&out, binary.LittleEndian, crc.Sum64()); err != nil {
		t.Fatalf("append checksum failed: %v", err)
	}
	return out.Bytes()
}

type outputTestRDBReader struct {
	ChannelReader
	payload []byte
}

func (r outputTestRDBReader) IoReader() *bufio.Reader {
	return bufio.NewReader(bytes.NewReader(r.payload))
}

func (r outputTestRDBReader) RunId() string { return "r1" }
func (r outputTestRDBReader) Left() int64   { return 1000 }
func (r outputTestRDBReader) Size() int64   { return int64(len(r.payload)) }

type rdbCheckpointRecordingRedis struct {
	*fakeNamespaceRedis
	commands         []string
	checkpointWrites int
}

func (c *rdbCheckpointRecordingRedis) Do(cmd string, args ...interface{}) (interface{}, error) {
	cmd = strings.ToLower(cmd)
	c.commands = append(c.commands, cmd)
	switch cmd {
	case "restore":
		return "OK", nil
	case "hset":
		c.checkpointWrites++
	}
	return c.fakeNamespaceRedis.Do(cmd, args...)
}

func TestSendRdbCorruptFooterDoesNotWriteCheckpoint(t *testing.T) {
	const checkpointKey = "test-rdb-checkpoint"
	payload := buildOutputTestRDBPayload(t, []byte{rdb.RdbTypeString, 1, 'k', 1, 'v', rdb.RdbFlagEOF})
	for _, tc := range []struct {
		name       string
		corrupt    bool
		wantWrites int
		wantOffset string
	}{
		{name: "valid_footer", wantWrites: 1, wantOffset: "1000"},
		{name: "corrupt_footer", corrupt: true, wantWrites: 0, wantOffset: "50"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader := outputTestRDBReader{payload: append([]byte(nil), payload...)}
			if tc.corrupt {
				reader.payload[len(reader.payload)-1] ^= 1
			}
			target := newFakeNamespaceRedis()
			seedFakeNamespaceHash(t, target, checkpointKey, []interface{}{"r1_runid", "r1", "r1_offset", "50"})
			recorder := &rdbCheckpointRecordingRedis{fakeNamespaceRedis: target}
			ro := NewRedisOutput(RedisOutputConfig{
				InputName:                  t.Name(),
				CheckpointName:             checkpointKey,
				EnableResumeFromBreakPoint: true,
				ReplayRdbParallel:          1,
				ReplayRdbEnableRestore:     true,
				MaxProtoBulkLen:            1024,
				Redis:                      config.RedisConfig{Type: config.RedisTypeStandalone, Version: "7.4.1"},
			})
			ro.newRedisConn = func(context.Context) (redisclient.Redis, error) { return recorder, nil }
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			err := ro.SendRdb(ctx, reader)
			offset := target.hashes[checkpointKey]["r1_offset"]
			t.Logf("input=%x SendRdb error=%v commands=%v checkpoint writes=%d offset=%s",
				reader.payload, err, recorder.commands, recorder.checkpointWrites, offset)

			if tc.corrupt {
				if !errors.Is(err, pkgCommon.ErrCorrupted) {
					t.Errorf("SendRdb error = %v, want ErrCorrupted", err)
				}
			} else {
				if err != nil {
					t.Errorf("SendRdb error = %v, want nil for valid RDB", err)
				}
				if got := strings.Join(recorder.commands, " "); got != "restore hset" {
					t.Errorf("commands = %q, want RESTORE followed by HSET", got)
				}
			}
			if recorder.checkpointWrites != tc.wantWrites || offset != tc.wantOffset {
				t.Errorf("checkpoint writes=%d offset=%q, want writes=%d offset=%q",
					recorder.checkpointWrites, offset, tc.wantWrites, tc.wantOffset)
			}
		})
	}
}

func TestSendAofRejectsInjectedTxnExecReplyError(t *testing.T) {
	ro := newReplyTestOutput()
	ro.cfg.CanTransaction = true

	batcher := &fakeReplyBatcher{
		execReplies: []interface{}{
			"OK",
			"QUEUED",
			[]interface{}{common.RedisError("EXECABORT injected integration failure")},
		},
	}
	redis := &fakeReplyRedis{batcher: batcher}
	ro.newRedisConn = func(context.Context) (redisclient.Redis, error) {
		return redis, nil
	}

	reader, writer := io.Pipe()
	releaseWriter := make(chan struct{})
	writerDone := make(chan error, 1)
	go func() {
		defer close(writerDone)
		writeAofCommand(t, writer, "MULTI")
		writeAofCommand(t, writer, "SET", "fault:key", "value")
		writeAofCommand(t, writer, "EXEC")
		<-releaseWriter
		writerDone <- writer.Close()
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	err := ro.sendAof(ctx, "run-1", bufio.NewReader(reader), 0, 0)
	close(releaseWriter)

	select {
	case closeErr := <-writerDone:
		if closeErr != nil {
			t.Fatalf("close pipe writer failed: %v", closeErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for pipe writer shutdown")
	}

	if err == nil {
		t.Fatal("expected error")
	}
	if !strings.Contains(err.Error(), "exec[0]") {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(batcher.cmds) < 2 {
		t.Fatalf("unexpected batch commands: %v", batcher.cmds)
	}
	if batcher.cmds[0] != "multi" {
		t.Fatalf("expected transaction batch to start with multi, got %v", batcher.cmds)
	}
	if batcher.cmds[len(batcher.cmds)-1] != "exec" {
		t.Fatalf("expected transaction batch to end with exec, got %v", batcher.cmds)
	}
}

func TestParseAofCommandEncodesMultiDigitSelectDB(t *testing.T) {
	ro := newReplyTestOutput()
	replayQuit := usync.NewWaitCloser(nil)
	sendBuf := make(chan cmdExecution, 4)

	var payload bytes.Buffer
	writeAofCommand(t, &payload, "SELECT", "10")
	writeAofCommand(t, &payload, "SET", "k", "v")

	err := ro.parseAofCommand(replayQuit, bufio.NewReader(bytes.NewReader(payload.Bytes())), 100, sendBuf)
	if !errors.Is(err, io.EOF) {
		t.Fatalf("expected EOF, got %v", err)
	}

	selectCmd := <-sendBuf
	if selectCmd.Cmd != "select" {
		t.Fatalf("expected select command, got %q", selectCmd.Cmd)
	}
	if got := string(selectCmd.Args[0].([]byte)); got != "10" {
		t.Fatalf("unexpected select arg: got %q want %q", got, "10")
	}
	if selectCmd.Db != 10 {
		t.Fatalf("unexpected select db: got %d want %d", selectCmd.Db, 10)
	}

	setCmd := <-sendBuf
	if setCmd.Cmd != "set" {
		t.Fatalf("expected set command, got %q", setCmd.Cmd)
	}
	if setCmd.Db != 10 {
		t.Fatalf("unexpected set db: got %d want %d", setCmd.Db, 10)
	}
}

func TestAOFParserKeepsCompletePrefix(t *testing.T) {
	const startOffset int64 = 100
	ro := newReplyTestOutput()
	replayQuit := usync.NewWaitCloser(nil)
	sendBuf := make(chan cmdExecution, 8)

	var payload bytes.Buffer
	writeAofCommand(t, &payload, "SELECT", "2")
	selectOffset := startOffset + int64(payload.Len())
	writeAofCommand(t, &payload, "INCRBY", "count", "3")
	incrbyOffset := startOffset + int64(payload.Len())
	payload.WriteString("*2\r\n$4\r\nINCR\r\n$5\r\nco")

	err := ro.parseAofCommand(replayQuit, bufio.NewReader(&payload), startOffset, sendBuf)
	if err == nil {
		t.Error("parseAofCommand returned nil for a truncated command")
	}
	if got := len(sendBuf); got != 2 {
		t.Fatalf("queued %d commands, want 2 (parser error: %v)", got, err)
	}

	want := []cmdExecution{
		{Cmd: "select", Db: 2, Args: []interface{}{[]byte("2")}, Offset: selectOffset},
		{Cmd: "incrby", Db: 2, Args: []interface{}{[]byte("count"), []byte("3")}, Offset: incrbyOffset},
	}
	for i, expected := range want {
		got := <-sendBuf
		if got.Cmd != expected.Cmd || got.Db != expected.Db || got.Offset != expected.Offset || !reflect.DeepEqual(got.Args, expected.Args) {
			t.Errorf("command %d = %q DB=%d args=%q offset=%d, want %q DB=%d args=%q offset=%d",
				i+1, got.Cmd, got.Db, got.Args, got.Offset, expected.Cmd, expected.Db, expected.Args, expected.Offset)
		}
	}
}

func TestParseAofCommandEncodesResumeStartDB(t *testing.T) {
	ro := newReplyTestOutput()
	ro.startDbId = 12
	replayQuit := usync.NewWaitCloser(nil)
	sendBuf := make(chan cmdExecution, 2)

	err := ro.parseAofCommand(replayQuit, bufio.NewReader(bytes.NewReader(nil)), 42, sendBuf)
	if !errors.Is(err, io.EOF) {
		t.Fatalf("expected EOF, got %v", err)
	}

	selectCmd := <-sendBuf
	if selectCmd.Cmd != "select" {
		t.Fatalf("expected select command, got %q", selectCmd.Cmd)
	}
	if got := string(selectCmd.Args[0].([]byte)); got != "12" {
		t.Fatalf("unexpected select arg: got %q want %q", got, "12")
	}
	if selectCmd.Offset != 42 {
		t.Fatalf("unexpected offset: got %d want %d", selectCmd.Offset, 42)
	}
}

func TestParseAofCommandEncodesMappedMultiDigitTargetDB(t *testing.T) {
	ro := newReplyTestOutput()
	ro.cfg.TargetDbMap = map[int]int{1: 15}
	replayQuit := usync.NewWaitCloser(nil)
	sendBuf := make(chan cmdExecution, 4)

	var payload bytes.Buffer
	writeAofCommand(t, &payload, "SELECT", "1")
	writeAofCommand(t, &payload, "SET", "k", "v")

	err := ro.parseAofCommand(replayQuit, bufio.NewReader(bytes.NewReader(payload.Bytes())), 0, sendBuf)
	if !errors.Is(err, io.EOF) {
		t.Fatalf("expected EOF, got %v", err)
	}

	selectCmd := <-sendBuf
	if got := string(selectCmd.Args[0].([]byte)); got != "15" {
		t.Fatalf("unexpected mapped select arg: got %q want %q", got, "15")
	}
	if selectCmd.Db != 15 {
		t.Fatalf("unexpected mapped db: got %d want %d", selectCmd.Db, 15)
	}

	setCmd := <-sendBuf
	if setCmd.Db != 15 {
		t.Fatalf("unexpected mapped set db: got %d want %d", setCmd.Db, 15)
	}
}

type fakeReplyBatcher struct {
	cmds           []string
	args           [][]interface{}
	execReplies    []interface{}
	execErr        error
	receiveReplies []interface{}
	receiveErr     error
	receiveDelay   time.Duration
}

func (b *fakeReplyBatcher) Put(cmd string, args ...interface{}) error {
	b.cmds = append(b.cmds, cmd)
	b.args = append(b.args, append([]interface{}{}, args...))
	return nil
}

func (b *fakeReplyBatcher) Exec() ([]interface{}, error) {
	if b.execErr != nil {
		return nil, b.execErr
	}
	var replies []interface{}
	if b.execReplies != nil {
		replies = append([]interface{}{}, b.execReplies...)
	} else {
		replies = make([]interface{}, len(b.cmds))
		for i := range replies {
			replies[i] = "OK"
		}
	}
	return b.checkReplies(replies)
}

func (b *fakeReplyBatcher) Len() int {
	return len(b.cmds)
}

func (b *fakeReplyBatcher) Dispatch() error {
	return nil
}

func (b *fakeReplyBatcher) Receive() ([]interface{}, error) {
	if b.receiveDelay > 0 {
		time.Sleep(b.receiveDelay)
	}
	if b.receiveErr != nil {
		return nil, b.receiveErr
	}
	if b.receiveReplies != nil {
		return b.checkReplies(append([]interface{}{}, b.receiveReplies...))
	}
	return b.Exec()
}

func (b *fakeReplyBatcher) checkReplies(replies []interface{}) ([]interface{}, error) {
	if len(b.cmds) >= 2 && b.cmds[0] == "multi" && b.cmds[len(b.cmds)-1] == "exec" {
		if err := common.CheckTxnRepliesError(replies, len(b.cmds)-2); err != nil {
			return nil, err
		}
		return replies, nil
	}
	if err := common.CheckRepliesError(replies); err != nil {
		return nil, err
	}
	return replies, nil
}

type fakeReplyRedis struct {
	batcher common.CmdBatcher
}

func (f *fakeReplyRedis) Close() error { return nil }

func (f *fakeReplyRedis) Do(string, ...interface{}) (interface{}, error) { return "OK", nil }

func (f *fakeReplyRedis) Send(string, ...interface{}) error { return nil }

func (f *fakeReplyRedis) SendAndFlush(string, ...interface{}) error { return nil }

func (f *fakeReplyRedis) Receive() (interface{}, error) { return "OK", nil }

func (f *fakeReplyRedis) ReceiveString() (string, error) { return "OK", nil }

func (f *fakeReplyRedis) ReceiveBool() (bool, error) { return true, nil }

func (f *fakeReplyRedis) BufioReader() *bufio.Reader { return nil }

func (f *fakeReplyRedis) BufioWriter() *bufio.Writer { return nil }

func (f *fakeReplyRedis) Flush() error { return nil }

func (f *fakeReplyRedis) RedisType() config.RedisType { return config.RedisTypeStandalone }

func (f *fakeReplyRedis) Addresses() []string { return nil }

func (f *fakeReplyRedis) NewBatcher(bool) common.CmdBatcher { return f.batcher }

func (f *fakeReplyRedis) NewTxnBatcher() common.CmdBatcher { return f.batcher }

func (f *fakeReplyRedis) IterateNodes(func(string, interface{}, error), string, ...interface{}) {}

func newReplyTestOutput() *RedisOutput {
	return NewRedisOutput(RedisOutputConfig{
		InputName:              "127.0.0.1:6379",
		CheckpointName:         "redis-gunyu-checkpoint:test-check-replies",
		TargetDb:               -1,
		BatchCmdCount:          1,
		BatchBufferSize:        1024,
		BatchTicker:            time.Hour,
		KeepaliveTicker:        time.Hour,
		UpdateCheckpointTicker: time.Hour,
		Redis: config.RedisConfig{
			Type: config.RedisTypeStandalone,
		},
	})
}

func writeAofCommand(t *testing.T, w io.Writer, args ...string) {
	t.Helper()

	arr := redisclient.NewArray()
	for _, arg := range args {
		arr.AppendBulkBytes([]byte(arg))
	}
	if _, err := io.Copy(w, bytes.NewReader(redisclient.MustEncodeToBytes(arr))); err != nil {
		t.Fatalf("write aof command failed: %v", err)
	}
}

var _ redisclient.Redis = (*fakeReplyRedis)(nil)

func TestAOFParserProjectsKeysAfterDBSelection(t *testing.T) {
	ro := newReplyTestOutput()
	ro.outFilter.InsertDbBlackList([]int{3})
	ro.outFilter.InsertPrefixKeyBlackList([]string{"drop:"})
	wait := usync.NewWaitCloser(nil)
	defer wait.Close(nil)
	sendBuf := make(chan cmdExecution, 12)

	var payload bytes.Buffer
	var offsets []int64
	for _, command := range [][]string{
		{"SELECT", "3"},
		{"SET", "ignored", "v"},
		{"SELECT", "2"},
		{"MSET", "keep:a", "A", "drop:x", "X", "keep:b", "B"},
		{"MSETNX", "keep:c", "C", "drop:x", "X"},
		{"INCR", "keep:d"},
	} {
		writeAofCommand(t, &payload, command...)
		offsets = append(offsets, int64(payload.Len()))
	}

	if err := ro.parseAofCommand(wait, bufio.NewReader(&payload), 0, sendBuf); !errors.Is(err, io.EOF) {
		t.Fatalf("parseAofCommand = %v, want EOF", err)
	}
	want := []cmdExecution{
		{Cmd: "select", Db: 2, Args: []interface{}{[]byte("2")}, Offset: offsets[2]},
		{Cmd: "mset", Db: 2, Args: []interface{}{[]byte("keep:a"), []byte("A"), []byte("keep:b"), []byte("B")}, Offset: offsets[3]},
		{Cmd: "incr", Db: 2, Args: []interface{}{[]byte("keep:d")}, Offset: offsets[5]},
	}
	gotCount := len(sendBuf)
	if gotCount != len(want) {
		t.Errorf("queued %d commands, want %d", gotCount, len(want))
	}
	for i := 0; i < gotCount; i++ {
		got := <-sendBuf
		if i >= len(want) {
			t.Errorf("unexpected command %d: %s DB=%d args=%q offset=%d", i+1, got.Cmd, got.Db, got.Args, got.Offset)
			continue
		}
		expected := want[i]
		if got.Cmd != expected.Cmd || got.Db != expected.Db || got.Offset != expected.Offset || !reflect.DeepEqual(got.Args, expected.Args) {
			t.Errorf("command %d = %s DB=%d args=%q offset=%d, want %s DB=%d args=%q offset=%d",
				i+1, got.Cmd, got.Db, got.Args, got.Offset, expected.Cmd, expected.Db, expected.Args, expected.Offset)
		}
	}
}
