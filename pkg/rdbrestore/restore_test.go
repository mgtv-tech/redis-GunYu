package rdbrestore

import (
	"errors"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/mgtv-tech/redis-GunYu/pkg/rdb"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
)

type replayListParser struct {
	rdb.Parser
	key          []byte
	dump         []byte
	split        bool
	continuation bool
	sequence     []string
}

var _ rdb.Parser = (*replayListParser)(nil)

func (*replayListParser) Type() int            { return rdb.RdbObjectList }
func (p *replayListParser) FirstBin() bool     { return !p.continuation }
func (*replayListParser) CanRestore() bool     { return true }
func (p *replayListParser) IsSplited() bool    { return p.split }
func (p *replayListParser) ValueDumpSize() int { return len(p.dump) }
func (p *replayListParser) CreateValueDump() []byte {
	return append([]byte(nil), p.dump...)
}

func (p *replayListParser) ExecCmd(cb rdb.RdbObjExecutor) {
	sequence := p.sequence
	if sequence == nil {
		sequence = []string{"a", "b"}
	}
	for _, value := range sequence {
		if err := cb("RPUSH", p.key, []byte(value)); err != nil {
			panic(err)
		}
	}
}

func TestOrdinaryReplayIgnoreSpansAllBins(t *testing.T) {
	c := newRecordingReplayClient(t)
	replay := RdbReplay{Client: c, KeyExists: "ignore"}
	play := func(key string, continuation bool) {
		t.Helper()
		p := &replayListParser{key: []byte(key), split: true, continuation: continuation}
		if err := replay.Replay(&rdb.BinEntry{Key: p.key, ObjectParser: p}); err != nil {
			t.Fatal(err)
		}
	}
	play("existing", false)
	play("existing", true)
	if len(c.calls) != 1 || c.calls[0].cmd != "EXISTS" || c.ttl != existingReplayTTL || !reflect.DeepEqual(c.values, []string{"old"}) {
		t.Fatalf("ignored object: calls=%v values=%v TTL=%d", c.calls, c.values, c.ttl)
	}
	// Select a new, initially absent key in this single-key recording client.
	c.values, c.ttl = nil, 0
	play("next", false)
	play("next", true)
	if !reflect.DeepEqual(c.values, []string{"a", "b", "a", "b"}) {
		t.Fatalf("next object: values=%v", c.values)
	}
}

type replayModuleParser struct{ *replayListParser }

func (*replayModuleParser) Type() int { return rdb.RdbObjectModule }

type replayCall struct {
	method string
	cmd    string
	args   []interface{}
}

type recordingReplayClient struct {
	client.Redis
	t               *testing.T
	calls           []replayCall
	pending         []replayCall
	flushed         []replayCall
	values          []string
	ttl             uint64
	restoreCalls    int
	firstRestoreErr error
	fault           replayPipelineFault
}

type replayPipelineFault struct {
	method string
	at     int
	seen   int
	err    error
}

func (f *replayPipelineFault) inject(method string) error {
	if f.method == method {
		f.seen++
		if f.seen == f.at {
			return f.err
		}
	}
	return nil
}

const existingReplayTTL uint64 = 120_000

func newRecordingReplayClient(t *testing.T) *recordingReplayClient {
	return &recordingReplayClient{
		t: t, values: []string{"old"}, ttl: existingReplayTTL,
		firstRestoreErr: errors.New("BUSYKEY Target key name already exists"),
	}
}

func (c *recordingReplayClient) record(method, cmd string, args []interface{}) replayCall {
	copied := append([]interface{}(nil), args...)
	for i, arg := range copied {
		if b, ok := arg.([]byte); ok {
			copied[i] = append([]byte(nil), b...)
		}
	}
	call := replayCall{method, strings.ToUpper(cmd), copied}
	c.calls = append(c.calls, call)
	return call
}

func (c *recordingReplayClient) Do(cmd string, args ...interface{}) (interface{}, error) {
	call := c.record("Do", cmd, args)
	switch call.cmd {
	case "EXISTS":
		if len(c.values) == 0 {
			return int64(0), nil
		}
		return int64(1), nil
	case "DEL":
		c.values, c.ttl = nil, 0
		return int64(1), nil
	case "PEXPIRE":
		c.ttl = args[1].(uint64)
		return int64(1), nil
	case "RESTORE":
		c.restoreCalls++
		switch c.restoreCalls {
		case 1:
			if c.firstRestoreErr != nil {
				return nil, c.firstRestoreErr
			}
			c.values, c.ttl = []string{"a", "b"}, args[1].(uint64)
			return "OK", nil
		case 2:
			if len(args) == 4 && args[3] == "REPLACE" {
				// The opaque fixture dump represents the same list as ExecCmd.
				c.values, c.ttl = []string{"a", "b"}, args[1].(uint64)
				return "OK", nil
			}
			c.t.Fatalf("second RESTORE must specify REPLACE, got %v", args)
		default:
			c.t.Fatalf("RESTORE exceeded two calls, got %d", c.restoreCalls)
		}
	default:
		c.t.Fatalf("unexpected Do command %s %v", cmd, args)
	}
	return nil, nil
}

func (c *recordingReplayClient) Send(cmd string, args ...interface{}) error {
	call := c.record("Send", cmd, args)
	if call.cmd != "RPUSH" {
		c.t.Fatalf("unexpected Send command %s %v", cmd, args)
	}
	if err := c.fault.inject("Send"); err != nil {
		return err
	}
	c.pending = append(c.pending, call)
	return nil
}

func (c *recordingReplayClient) Flush() error {
	c.record("Flush", "", nil)
	c.flushed = append(c.flushed, c.pending...)
	c.pending = nil
	// Keep replies readable even when reporting the injected Flush error.
	return c.fault.inject("Flush")
}

func (c *recordingReplayClient) Receive() (interface{}, error) {
	if len(c.flushed) == 0 {
		c.t.Fatal("Receive without a flushed command")
	}
	call := c.flushed[0]
	c.flushed = c.flushed[1:]
	c.record("Receive", call.cmd, call.args)
	if err := c.fault.inject("Receive"); err != nil {
		return nil, err
	}
	c.values = append(c.values, string(call.args[1].([]byte)))
	return int64(len(c.values)), nil
}

func TestOrdinaryReplayExistingKeyPolicy(t *testing.T) {
	for _, restore := range []bool{false, true} {
		path := "commands"
		if restore {
			path = "restore"
		}
		t.Run(path, func(t *testing.T) {
			for _, policy := range []string{"replace", "ignore", "error"} {
				t.Run(policy, func(t *testing.T) {
					key := []byte("k")
					dump := []byte("listdump")
					entry := &rdb.BinEntry{
						Key:          key,
						ObjectParser: &replayListParser{key: key, dump: dump},
					}
					if !restore && policy == "ignore" {
						entry.ExpireAt = 1 // Already expired, so Replay would use a 1 ms TTL.
					}
					c := newRecordingReplayClient(t)
					t.Cleanup(func() {
						if t.Failed() {
							t.Logf("command trace: %+v", c.calls)
						}
					})
					replay := RdbReplay{
						Client:          c,
						RedisVersion:    "7.4.1",
						EnableRestore:   restore,
						MaxProtoBulkLen: 128,
						KeyExists:       policy,
					}
					err := replay.Replay(entry)

					wantValues, wantTTL := []string{"old"}, existingReplayTTL
					wantCalls := []replayCall{{"Do", "EXISTS", []interface{}{[]byte("k")}}}
					if restore {
						wantCalls = []replayCall{{"Do", "RESTORE", []interface{}{[]byte("k"), uint64(0), []byte("listdump")}}}
					}
					if policy == "replace" {
						wantValues, wantTTL = []string{"a", "b"}, 0
						if restore {
							wantCalls = append(wantCalls, replayCall{"Do", "RESTORE", []interface{}{[]byte("k"), uint64(0), []byte("listdump"), "REPLACE"}})
						} else {
							pushA := []interface{}{[]byte("k"), []byte("a")}
							pushB := []interface{}{[]byte("k"), []byte("b")}
							wantCalls = append(wantCalls,
								replayCall{"Do", "DEL", []interface{}{[]byte("k")}},
								replayCall{"Send", "RPUSH", pushA},
								replayCall{"Send", "RPUSH", pushB},
								replayCall{"Flush", "", nil},
								replayCall{"Receive", "RPUSH", pushA},
								replayCall{"Receive", "RPUSH", pushB},
							)
						}
					}
					if wantErr := policy == "error"; (err != nil) != wantErr {
						t.Errorf("Replay error = %v, want non-nil = %t", err, wantErr)
					}
					if !reflect.DeepEqual(c.values, wantValues) || c.ttl != wantTTL {
						t.Errorf("key k: got list %q, TTL %d ms; want list %q, TTL %d ms", c.values, c.ttl, wantValues, wantTTL)
					}
					if !reflect.DeepEqual(c.calls, wantCalls) {
						t.Errorf("commands: got %+v; want %+v", c.calls, wantCalls)
					}
				})
			}
		})
	}
}

func TestOrdinaryReplayPathAndTTL(t *testing.T) {
	cases := []struct {
		name           string
		dumpSize       int
		split          bool
		module         bool
		disableRestore bool
		expiresIn      time.Duration
		badFormat      bool
		wantWrites     []string
	}{
		{name: "list_at_limit_no_expiry", dumpSize: 8, wantWrites: []string{"RESTORE"}},
		{name: "list_above_limit", dumpSize: 9, wantWrites: []string{"RPUSH", "RPUSH"}},
		{name: "split_list_at_limit", dumpSize: 8, split: true, wantWrites: []string{"RPUSH", "RPUSH"}},
		{name: "module_with_restore", dumpSize: 8, module: true, wantWrites: []string{"RESTORE"}},
		{name: "module_without_restore", dumpSize: 8, module: true, disableRestore: true},
		{name: "restore_expired", dumpSize: 8, expiresIn: -time.Second, wantWrites: []string{"RESTORE"}},
		{name: "restore_future_expiry", dumpSize: 8, expiresIn: time.Minute, wantWrites: []string{"RESTORE"}},
		{name: "commands_future_expiry", dumpSize: 9, expiresIn: time.Minute, wantWrites: []string{"RPUSH", "RPUSH", "PEXPIRE"}},
		{name: "bad_format_fallback_preserves_expiry", dumpSize: 8, expiresIn: time.Minute, badFormat: true, wantWrites: []string{"RESTORE", "RPUSH", "RPUSH", "PEXPIRE"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			key := []byte(t.Name())
			list := &replayListParser{key: key, dump: make([]byte, tc.dumpSize), split: tc.split}
			entry := &rdb.BinEntry{Key: key, ObjectParser: list}
			if tc.module {
				entry.ObjectParser = &replayModuleParser{list}
			}
			if tc.expiresIn != 0 {
				entry.ExpireAt = uint64(time.Now().Add(tc.expiresIn).UnixMilli())
			}
			c := &recordingReplayClient{t: t}
			if tc.badFormat {
				c.firstRestoreErr = errors.New("ERR Bad data format")
			}
			replay := RdbReplay{
				Client: c, RedisVersion: "7.4.1", EnableRestore: !tc.disableRestore,
				MaxProtoBulkLen: 8, KeyExists: "replace",
			}
			before := uint64(time.Now().UnixMilli())
			err := replay.Replay(entry)
			after := uint64(time.Now().UnixMilli())
			if tc.disableRestore {
				if err == nil || !strings.Contains(err.Error(), "module object requires RESTORE") {
					t.Errorf("Replay error = %v, want module requires RESTORE error", err)
				}
			} else if err != nil {
				t.Errorf("Replay error = %v, want nil", err)
			}

			var minTTL, maxTTL uint64
			switch {
			case tc.expiresIn < 0:
				minTTL, maxTTL = 1, 1
			case tc.expiresIn > 0:
				minTTL, maxTTL = entry.ExpireAt-after, entry.ExpireAt-before
			}
			var writes []string
			for _, call := range c.calls {
				if call.method == "Receive" || call.method == "Flush" || call.cmd == "EXISTS" {
					continue
				}
				writes = append(writes, call.cmd)
				if len(call.args) == 0 || !reflect.DeepEqual(call.args[0], key) {
					t.Errorf("%s args = %v, want key %q", call.cmd, call.args, key)
				}
				if call.cmd == "RESTORE" || call.cmd == "PEXPIRE" {
					if len(call.args) < 2 {
						t.Fatalf("%s has no TTL argument: %v", call.cmd, call.args)
					}
					ttl, ok := call.args[1].(uint64)
					if !ok || ttl < minTTL || ttl > maxTTL {
						t.Errorf("%s TTL = %v, want [%d, %d] ms", call.cmd, call.args[1], minTTL, maxTTL)
					}
				}
			}
			if !reflect.DeepEqual(writes, tc.wantWrites) {
				t.Errorf("writes = %v, want %v; full trace = %+v", writes, tc.wantWrites, c.calls)
			}
			if !tc.disableRestore && !reflect.DeepEqual(c.values, []string{"a", "b"}) {
				t.Errorf("list = %q, want [a b]", c.values)
			}
		})
	}
}

func TestOrdinaryReplayBatchBoundaryAndErrors(t *testing.T) {
	cases := []struct {
		name        string
		commands    int
		failMethod  string
		failAt      int
		wantSends   int
		wantReplies int
	}{
		{name: "99_commands", commands: 99, wantSends: 99, wantReplies: 99},
		{name: "100_commands", commands: 100, wantSends: 100, wantReplies: 100},
		{name: "101_commands", commands: 101, wantSends: 101, wantReplies: 101},
		{name: "send_3_fails", commands: 101, failMethod: "Send", failAt: 3, wantSends: 3},
		{name: "receive_100_fails", commands: 101, failMethod: "Receive", failAt: 100, wantSends: 100, wantReplies: 100},
		{name: "first_flush_fails", commands: 2, failMethod: "Flush", failAt: 1, wantSends: 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			key := []byte("k")
			sequence := make([]string, tc.commands)
			for i := range sequence {
				sequence[i] = strconv.Itoa(i + 1)
			}
			c := &recordingReplayClient{t: t}
			var injected error
			if tc.failMethod != "" {
				injected = errors.New("injected " + tc.failMethod + " failure")
				c.fault = replayPipelineFault{method: tc.failMethod, at: tc.failAt, err: injected}
			}
			t.Cleanup(func() {
				if t.Failed() {
					for _, call := range c.calls {
						t.Logf("%s %s %q", call.method, call.cmd, call.args)
					}
				}
			})
			replay := RdbReplay{Client: c, RedisVersion: "7.4.1", KeyExists: "replace"}
			err := replay.Replay(&rdb.BinEntry{
				Key: key, ObjectParser: &replayListParser{key: key, sequence: sequence},
			})
			if injected == nil {
				if err != nil {
					t.Errorf("Replay error = %v, want nil", err)
				}
				if !reflect.DeepEqual(c.values, sequence) {
					t.Errorf("replayed list = %q, want %q", c.values, sequence)
				}
			} else if err == nil || !strings.Contains(err.Error(), injected.Error()) {
				t.Errorf("Replay error = %v, want %q from %s call %d", err, injected, tc.failMethod, tc.failAt)
			}

			var sends, replies int
			for _, call := range c.calls {
				var index int
				switch call.method {
				case "Send":
					index = sends
					sends++
					if sends == 101 && replies != 100 {
						t.Errorf("Send 101 occurred after %d replies, want 100", replies)
					}
				case "Receive":
					index = replies
					replies++
				default:
					continue
				}
				if index >= len(sequence) {
					t.Fatalf("unexpected %s call %d after %d input commands", call.method, index+1, len(sequence))
				}
				wantArgs := []interface{}{[]byte("k"), []byte(sequence[index])}
				if call.cmd != "RPUSH" || !reflect.DeepEqual(call.args, wantArgs) {
					t.Errorf("%s %d = %s %q, want RPUSH %q", call.method, index+1, call.cmd, call.args, wantArgs)
				}
			}
			if sends != tc.wantSends {
				t.Errorf("Send calls = %d, want %d", sends, tc.wantSends)
			}
			if replies != tc.wantReplies {
				t.Errorf("Receive calls = %d, want %d", replies, tc.wantReplies)
			}
		})
	}
}
