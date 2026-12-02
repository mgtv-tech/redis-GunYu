package keyspec

import (
	"reflect"
	"testing"
)

func TestCommandKeysModuleMergeUsesDestinationOnly(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		cmd  string
		args [][]byte
		want []string
	}{
		{
			name: "cms.merge",
			cmd:  "cms.merge",
			args: [][]byte{[]byte("dst{t}"), []byte("2"), []byte("src1{t}"), []byte("src2{t}")},
			want: []string{"dst{t}"},
		},
		{
			name: "tdigest.merge",
			cmd:  "tdigest.merge",
			args: [][]byte{[]byte("dst{t}"), []byte("2"), []byte("src1{t}"), []byte("src2{t}")},
			want: []string{"dst{t}"},
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, ok := CommandKeys(tc.cmd, tc.args)
			if !ok {
				t.Fatalf("CommandKeys(%s) reported unsupported", tc.cmd)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("CommandKeys(%s)=%v, want %v", tc.cmd, got, tc.want)
			}
		})
	}
}

func TestCommandKeyIndexesDynamicArguments(t *testing.T) {
	tests := []struct {
		name    string
		cmd     string
		args    []string
		indexes []int
		keys    []string
		ok      bool
	}{
		{"eval_duplicate_keys", "EVAL", []string{"script", "2", "same", "same", "arg"}, []int{2, 3}, []string{"same", "same"}, true},
		{"xreadgroup_streams", "XREADGROUP", []string{"GROUP", "g", "c", "STREAMS", "s1", "s2", ">", ">"}, []int{4, 5}, []string{"s1", "s2"}, true},
		{"sort_store", "SORT", []string{"source", "BY", "nosort", "STORE", "dst"}, []int{0, 4}, []string{"source", "dst"}, true},
		{"sort_missing_destination", "SORT", []string{"source", "STORE"}, nil, nil, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			args := make([][]byte, len(tc.args))
			for i, arg := range tc.args {
				args[i] = []byte(arg)
			}
			if got, ok := CommandKeyIndexes(tc.cmd, args); ok != tc.ok || !reflect.DeepEqual(got, tc.indexes) {
				t.Errorf("CommandKeyIndexes(%s, %q) = %v, %t; want %v, %t", tc.cmd, tc.args, got, ok, tc.indexes, tc.ok)
			}
			if got, ok := CommandKeys(tc.cmd, args); ok != tc.ok || !reflect.DeepEqual(got, tc.keys) {
				t.Errorf("CommandKeys(%s, %q) = %q, %t; want %q, %t", tc.cmd, tc.args, got, ok, tc.keys, tc.ok)
			}
		})
	}
	t.Run("partial_projection", func(t *testing.T) {
		if !CommandAllowsPartialProjection("MSET") || CommandAllowsPartialProjection("MSETNX") {
			t.Error("expected partial projection for MSET and whole-command handling for MSETNX")
		}
	})
}

func TestClusterRoutingArgumentBoundaries(t *testing.T) {
	for _, tc := range []struct {
		cmd  string
		args []string
		keys []string
	}{
		{"XGROUP", []string{"CREATECONSUMER", "stream{a}", "group", "worker"}, []string{"stream{a}"}},
		{"XGROUP", []string{"HELP", "ignored"}, nil},
		{"XGROUP", []string{"DESTROY"}, nil},
		{"GEORADIUS", []string{"points", "1", "1", "2", "km", "STORE", "old", "STOREDIST", "new"}, []string{"points", "new"}},
		{"GEORADIUSBYMEMBER", []string{"points", "member", "1", "km", "STOREDIST", "STORE"}, []string{"points", "STORE"}},
		{"GEORADIUS", []string{"points", "1", "1", "2", "km", "STORE"}, nil},
		{"SORT", []string{"input", "BY", "nosort", "GET", "#", "STORE", "output"}, []string{"input", "output"}},
		{"SORT", []string{"input", "BY", "external:*", "STORE", "output"}, nil},
		{"SORT", []string{"input", "GET", "external:*", "STORE", "output"}, nil},
		{"SORT", []string{"input", "BY"}, nil},
		{"SORT", []string{"input", "GET"}, nil},
		{"SORT", []string{"input", "DESC"}, nil},
		{"EVAL", []string{"return 1", "x", "data"}, nil},
		{"FCALL", []string{"function", "2", "only-one"}, nil},
		{"XREADGROUP", []string{"GROUP", "g", "consumer", "STREAMS"}, nil},
		{"ZUNIONSTORE", []string{"dest", "2", "left", "right", "WEIGHTS", "3", "4"}, []string{"dest", "left", "right"}},
	} {
		args := make([][]byte, len(tc.args))
		for i, v := range tc.args {
			args[i] = []byte(v)
		}
		got, ok := CommandKeys(tc.cmd, args)
		if !reflect.DeepEqual(tc.keys, got) || ok != (tc.keys != nil) {
			t.Errorf("CommandKeys(%s,%q) = %q,%v; want %q", tc.cmd, tc.args, got, ok, tc.keys)
		}
	}
}
