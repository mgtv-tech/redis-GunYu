package keyspec

import (
	"github.com/stretchr/testify/require"
	"testing"
)

func TestFixedPositionsExcludeTimeoutsAndPairValues(t *testing.T) {
	for _, tc := range []struct {
		cmd        string
		args, want []string
	}{
		{"SET", []string{"binary\x00key", "value", "PX", "100"}, []string{"binary\x00key"}},
		{"MSET", []string{"a", "first", "b", "second"}, []string{"a", "b"}},
		{"BLPOP", []string{"a", "b", "0"}, []string{"a", "b"}},
		{"BRPOPLPUSH", []string{"from", "to", "5"}, []string{"from", "to"}},
		{"BRPOPLPUSH", []string{"from"}, nil}, {"BLPOP", []string{"only"}, nil}, {"GET", nil, nil}, {"unknown-layout", []string{"k"}, nil},
	} {
		args := make([][]byte, len(tc.args))
		for i, s := range tc.args {
			args[i] = []byte(s)
		}
		keys, ok := CommandKeys(tc.cmd, args)
		require.Equal(t, tc.want, keys, tc.cmd)
		require.Equal(t, len(tc.want) > 0, ok)
	}
}
