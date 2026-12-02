package cmd

import (
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/stretchr/testify/require"
)

func TestRDBPrintProducesRequestedFields(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "sample.rdb")
	payload := append([]byte("REDIS0009"), 0xfe, 0, 0, 1, 'k', 1, 'v', 0xff)
	payload = append(payload, make([]byte, 8)...)
	require.NoError(t, os.WriteFile(path, payload, 0600))

	for _, tc := range []struct {
		name           string
		noKey, noValue bool
		want           map[string]interface{}
	}{
		{"all_fields", false, false, map[string]interface{}{"key": "k", "val": "v"}},
		{"hide_value", false, true, map[string]interface{}{"key": "k"}},
		{"hide_key", true, false, map[string]interface{}{"val": "v"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stdout := os.Stdout
			t.Cleanup(func() { os.Stdout = stdout })
			cmd := NewRdbCmd()
			t.Cleanup(func() { _ = cmd.Stop() })
			output := filepath.Join(t.TempDir(), "print.jsonl")
			require.NoError(t, cmd.Print(path, &config.RdbCmdPrint{
				Output: output, NoLogKey: tc.noKey, NoLogValue: tc.noValue,
			}))
			file, err := os.Open(output)
			require.NoError(t, err)
			defer file.Close()
			decoder := json.NewDecoder(file)
			var record map[string]interface{}
			require.NoError(t, decoder.Decode(&record))
			require.ErrorIs(t, decoder.Decode(new(interface{})), io.EOF, "expected exactly one record")
			require.Equal(t, float64(0), record["db"])
			require.Equal(t, float64(0), record["ttl"])
			for _, field := range []string{"key", "val"} {
				expected, wantPresent := tc.want[field]
				actual, present := record[field]
				require.Equal(t, wantPresent, present, "field %s in %v", field, record)
				require.Equal(t, expected, actual, "field %s", field)
			}
		})
	}
	t.Run("missing_file", func(t *testing.T) {
		stdout := os.Stdout
		t.Cleanup(func() { os.Stdout = stdout })
		cmd := NewRdbCmd()
		t.Cleanup(func() { _ = cmd.Stop() })
		require.ErrorIs(t, cmd.Print(filepath.Join(dir, "missing.rdb"), &config.RdbCmdPrint{
			Output: filepath.Join(t.TempDir(), "print.jsonl"),
		}), os.ErrNotExist)
	})
}
