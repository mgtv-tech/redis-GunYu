package syncer

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"reflect"
	"testing"

	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/checkpoint"
	redisclient "github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	usync "github.com/mgtv-tech/redis-GunYu/pkg/sync"
)

func TestParseAofReplayUnitsSkipsGCTransaction(t *testing.T) {
	for _, mixed := range []bool{false, true} {
		name := "metadata-only"
		if mixed {
			name = "mixed-business-keys"
		}
		t.Run(name, func(t *testing.T) {
			ro := NewRedisOutput(RedisOutputConfig{InputName: "gc-replay", BatchCmdCount: 4, BatchBufferSize: 1024})
			tag := checkpoint.BisyncSlotTag(8338)
			namespace := "redis-gunyu-checkpoint-bisync:gc-replay"
			record := checkpoint.BisyncCommitRecordKey(namespace, tag, 9)
			stream := new(bytes.Buffer)
			write := func(args ...string) {
				arr := redisclient.NewArray()
				for _, arg := range args {
					arr.AppendBulkBytes([]byte(arg))
				}
				stream.Write(redisclient.MustEncodeToBytes(arr))
			}
			write("MULTI")
			write("HSET", checkpoint.BisyncGCFrontierKey(namespace, tag), "unit_seq", "9")
			if mixed {
				write("DEL", record, "user:{"+tag+"}")
			} else {
				write("DEL", record)
			}
			write("ZREM", checkpoint.BisyncCommitIndexKey(namespace, tag), record)
			write("EXEC")
			boundary := int64(stream.Len())
			write("INCRBY", "user:{"+tag+"}", "3")
			units := make(chan *bisyncReplayUnit, 4)
			err := ro.parseAofReplayUnits(usync.NewWaitCloser(nil), bufio.NewReader(bytes.NewReader(stream.Bytes())), 0, units)
			if !errors.Is(err, io.EOF) {
				t.Fatal(err)
			}
			want := 1
			if mixed {
				want = 2
			}
			if len(units) != want {
				t.Fatalf("got %d replay units, want %d", len(units), want)
			}
			var last *bisyncReplayUnit
			for unit := range units {
				last = unit
			}
			if last.Seq != int64(want) || last.StartOffset != boundary || last.EndOffset != int64(stream.Len()) || last.Commands[0].Cmd != "incrby" {
				t.Fatalf("incorrect business replay after GC transaction: %+v", last)
			}
		})
	}
}

func TestParseAofReplayUnitsKeepsMixedBusinessWrites(t *testing.T) {
	const internal = "redis-gunyu-bisync:internal:{t}"
	marker := checkpoint.BisyncMarkerKey("redis-gunyu-checkpoint-bisync:test", "t")
	for _, tt := range []struct {
		name      string
		whitelist []string
		stream    [][]string
		wantCmd   string
		wantKey   string
	}{
		{
			name:    "Redis omits MULTI for a single propagated DEL",
			stream:  [][]string{{"DEL", internal, "user:{t}"}},
			wantCmd: "del", wantKey: "user:{t}",
		},
		{
			name:    "last STORE sets business zset",
			stream:  [][]string{{"MULTI"}, {"SET", internal, "1"}, {"GEORADIUS", internal, "1", "1", "100", "km", "STORE", internal, "STORE", "user:{t}"}, {"EXEC"}},
			wantCmd: "georadius", wantKey: "user:{t}",
		},
		{
			name:      "marker before whitelist filtering",
			whitelist: []string{"user:"},
			stream:    [][]string{{"MULTI"}, {"SELECT", "0"}, {"SET", marker, "m"}, {"INCR", "user:mirrored"}, {"EXEC"}, {"INCR", "user:local"}},
			wantCmd:   "incr", wantKey: "user:local",
		},
		{
			name:      "filtering the first business command must not promote a later marker",
			whitelist: []string{"user:", "redis-gunyu-bisync:"},
			stream:    [][]string{{"MULTI"}, {"SET", "filtered", "1"}, {"SET", marker, "m"}, {"INCR", "user:local"}, {"EXEC"}},
			wantCmd:   "incr", wantKey: "user:local",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ro := NewRedisOutput(RedisOutputConfig{
				InputName: "gc-mixed", BatchCmdCount: 4, BatchBufferSize: 1024,
				Filter: config.FilterConfig{KeyFilter: &config.FilterKeyConfig{PrefixKeyWhitelist: tt.whitelist}},
			})
			units := parseBisyncTestStream(t, ro, tt.stream)
			if len(units) != 1 {
				t.Fatalf("got %d units, want one", len(units))
			}
			unit := <-units
			last := unit.Commands[len(unit.Commands)-1]
			if last.Cmd != tt.wantCmd || string(last.Args[len(last.Args)-1]) != tt.wantKey {
				t.Fatalf("got commands %+v, want %s for %s", unit.Commands, tt.wantCmd, tt.wantKey)
			}
		})
	}
}

func parseBisyncTestStream(t *testing.T, ro *RedisOutput, commands [][]string) chan *bisyncReplayUnit {
	t.Helper()
	var stream bytes.Buffer
	for _, args := range commands {
		arr := redisclient.NewArray()
		for _, arg := range args {
			arr.AppendBulkBytes([]byte(arg))
		}
		stream.Write(redisclient.MustEncodeToBytes(arr))
	}
	units := make(chan *bisyncReplayUnit, len(commands))
	err := ro.parseAofReplayUnits(usync.NewWaitCloser(nil), bufio.NewReader(&stream), 0, units)
	if !errors.Is(err, io.EOF) {
		t.Fatalf("parse failed: %v", err)
	}
	return units
}

func TestParseAofReplayUnitsLazyMarkerExpiry(t *testing.T) {
	marker := checkpoint.BisyncMarkerKey("redis-gunyu-checkpoint-bisync:a", "t")
	other := checkpoint.BisyncMarkerKey("redis-gunyu-checkpoint-bisync:b", "t")
	value, err := checkpoint.EncodeBisyncMarker(checkpoint.BisyncMarker{RunID: "source", UnitSeq: 1, Digest: "digest"})
	if err != nil {
		t.Fatal(err)
	}
	set := []string{"SET", marker, value, "PXAT", "1700000000000"}
	for _, tc := range []struct {
		name   string
		prefix [][]string
		mirror bool
	}{
		{"lazy del", [][]string{{"SELECT", "0"}, {"DEL", marker}, set}, true},
		{"lazy unlink", [][]string{{"UNLINK", marker}, set}, true},
		{"other marker", [][]string{{"DEL", other}, set}, false},
		{"multi-key delete", [][]string{{"DEL", marker, "user:another"}, set}, false},
		{"intervening filtered write", [][]string{{"DEL", marker}, {"SET", "filtered", "v"}, set}, false},
		{"different DB", [][]string{{"DEL", marker}, {"SELECT", "1"}, set}, false},
		{"invalid marker", [][]string{{"DEL", marker}, {"SET", marker, "ordinary-value"}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, whitelist := range []config.SliceString{nil, {"user:"}} {
				ro := NewRedisOutput(RedisOutputConfig{BatchCmdCount: 8, Filter: config.FilterConfig{
					KeyFilter: &config.FilterKeyConfig{PrefixKeyWhitelist: whitelist},
				}})
				stream := append([][]string{{"MULTI"}}, tc.prefix...)
				stream = append(stream, []string{"INCR", "user:counter"}, []string{"EXEC"}, []string{"INCR", "user:local"})
				units := parseBisyncTestStream(t, ro, stream)
				var increments []string
				for unit := range units {
					for _, cmd := range unit.Commands {
						if cmd.Cmd == "incr" {
							increments = append(increments, string(cmd.Args[0]))
						}
					}
				}
				want := []string{"user:counter", "user:local"}
				if tc.mirror {
					want = []string{"user:local"}
				}
				if !reflect.DeepEqual(increments, want) {
					t.Fatalf("whitelist=%v replayed increments=%v, want %v", whitelist, increments, want)
				}
			}
		})
	}
}
