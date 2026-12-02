package main

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"testing/iotest"

	"github.com/stretchr/testify/require"
)

func TestEvidenceGateReportsFailedEventAndStorageErrors(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "events")
	require.NoError(t, os.WriteFile(path, []byte("\n{}\n{\"Action\":\"run\",\"Test\":\"TestOrder\",\"Package\":\"orders\"}\n{\"Action\":\"fail\",\"Test\":\"TestOrder\",\"Package\":\"orders\"}\n"), 0600))
	r, closeFile, err := openInput(path)
	require.NoError(t, err)
	result, err := evaluate(r, []string{"orders"}, []string{"TestOrder"}, false)
	closeFile()
	require.NoError(t, err)
	require.Equal(t, []string{"orders:TestOrder"}, result.Failures)
	require.ElementsMatch(t, []string{"package:orders", "test:TestOrder"}, result.Missing)
	var b bytes.Buffer
	printSummary(&b, result)
	require.Contains(t, b.String(), "Failure: `orders:TestOrder`")
	require.Error(t, writeOutputs(result, dir, ""))
	require.Error(t, writeOutputs(result, "", dir))
	require.NoError(t, writeOutputs(result, "", ""))
	_, _, err = openInput(filepath.Join(dir, "absent"))
	require.ErrorIs(t, err, os.ErrNotExist)
	r, done, err := openInput("-")
	require.NoError(t, err)
	require.Same(t, os.Stdin, r)
	done()
	err = errors.New("evidence stream interrupted")
	_, got := evaluate(io.MultiReader(bytes.NewReader([]byte("\n")), iotest.ErrReader(err)), nil, nil, false)
	require.ErrorIs(t, got, err)
}
