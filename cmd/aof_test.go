package cmd

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/store"
	"github.com/stretchr/testify/require"
)

const aofTestChild = "REDIS_GUNYU_AOF_TEST_CHILD"

func TestAOFParseAndVerifyOutput(t *testing.T) {
	if os.Getenv(aofTestChild) == "1" {
		if err := runAOFTestChild(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		os.Exit(0)
	}

	const first = "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$3\r\nx\x00y\r\n"
	const second = "*2\r\n$4\r\nINCR\r\n$1\r\nn\r\n"
	const left = 100
	const secondStart = int64(left + len(first))
	payload := []byte(first + second)
	dir := t.TempDir()
	writer, err := store.NewAofWriter("aof-cli-test", dir, left, bytes.NewReader(payload), 1<<20, config.FlushPolicy{})
	require.NoError(t, err)
	writer.Start()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	waitErr := writer.Wait(ctx)
	require.NoError(t, writer.Close())
	require.NoError(t, ctx.Err())
	require.ErrorIs(t, waitErr, io.EOF)
	require.Equal(t, int64(left+len(payload)), writer.Right())

	path := filepath.Join(dir, "100.aof")
	fileBytes, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Len(t, fileBytes, 16+len(payload))
	require.Equal(t, payload, fileBytes[16:])
	t.Logf("100.aof length=%d, payload=%d, range=[%d,%d]", len(fileBytes), len(payload), left, writer.Right())

	t.Run("parse_ranges", func(t *testing.T) {
		for _, tc := range []struct {
			name         string
			offset, size int64
			want         []byte
		}{
			{"before_left", left - 1, -1, payload},
			{"second_command", secondStart, int64(len(second)), []byte(second)},
			{"cut_before_crlf", left, int64(len(first) - 2), []byte(first[:len(first)-2])},
			{"read_until_eof", secondStart, int64(len(payload) + 10), []byte(second)},
		} {
			t.Run(tc.name, func(t *testing.T) {
				got := checkAOFCommand(t, config.AofCmdFlags{Action: "parse", Path: path, Offset: tc.offset, Size: tc.size})
				requireAOFBytes(t, tc.want, got)
			})
		}
	})
	t.Run("verify_valid", func(t *testing.T) {
		got := checkAOFCommand(t, config.AofCmdFlags{Action: "verify", Path: path, Size: -1})
		requireAOFBytes(t, []byte("aof verify success"), got)
	})
	t.Run("verify_crc_mismatch", func(t *testing.T) {
		damaged := append([]byte(nil), fileBytes...)
		damaged[len(damaged)-1] ^= 1
		path := filepath.Join(t.TempDir(), "100.aof")
		require.NoError(t, os.WriteFile(path, damaged, 0600))
		got := checkAOFCommand(t, config.AofCmdFlags{Action: "verify", Path: path, Size: -1})
		require.True(t, bytes.HasPrefix(got, []byte("aof verify failed :")), "stdout=%q", got)
		require.Contains(t, string(got), "failed check CRC")
	})
}

// The child uses the production flag loader and exits before the testing
// harness can append its own PASS line to the binary output.
func runAOFTestChild() error {
	for i, arg := range os.Args {
		if arg == "--" {
			os.Args = append([]string{os.Args[0]}, os.Args[i+1:]...)
			flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ContinueOnError)
			if err := config.LoadFlags(); err != nil {
				return err
			}
			if config.GetFlag().Cmd != "aof" {
				return fmt.Errorf("expected -cmd aof, got %q", config.GetFlag().Cmd)
			}
			return NewAofCmd().Run()
		}
	}
	return fmt.Errorf("missing -- before AOF flags")
}

func captureAOFCommand(t *testing.T, args config.AofCmdFlags) []byte {
	t.Helper()
	out, err := os.CreateTemp(t.TempDir(), "stdout")
	require.NoError(t, err)
	defer out.Close()
	stdout, flags := os.Stdout, config.GetFlag().AofCmd
	defer func() {
		os.Stdout, config.GetFlag().AofCmd = stdout, flags
	}()
	os.Stdout, config.GetFlag().AofCmd = out, args
	cmd := NewAofCmd()
	defer cmd.Stop()
	require.NoError(t, cmd.Run())
	_, err = out.Seek(0, io.SeekStart)
	require.NoError(t, err)
	data, err := io.ReadAll(out)
	require.NoError(t, err)
	return data
}

func checkAOFCommand(t *testing.T, args config.AofCmdFlags) []byte {
	t.Helper()
	t.Logf("action=%s offset=%d size=%d path=%s", args.Action, args.Offset, args.Size, args.Path)
	inProcess := captureAOFCommand(t, args)
	bin, err := os.Executable()
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	child := exec.CommandContext(ctx, bin, "-test.run=^TestAOFParseAndVerifyOutput$", "--",
		"-cmd", "aof", "-aof.action", args.Action, "-aof.path", args.Path,
		"-aof.offset", strconv.FormatInt(args.Offset, 10), "-aof.size", strconv.FormatInt(args.Size, 10))
	child.Env = append(os.Environ(), aofTestChild+"=1")
	var stdout, stderr bytes.Buffer
	child.Stdout, child.Stderr = &stdout, &stderr
	err = child.Run()
	require.NoError(t, ctx.Err(), "child error=%v stderr=%q", err, stderr.Bytes())
	require.NotNil(t, child.ProcessState, "child error=%v stderr=%q", err, stderr.Bytes())
	t.Logf("exit=%d stdout=%q stderr=%q", child.ProcessState.ExitCode(), stdout.Bytes(), stderr.Bytes())
	require.Equal(t, 0, child.ProcessState.ExitCode())
	require.NoError(t, err)
	requireAOFBytes(t, inProcess, stdout.Bytes())
	return inProcess
}

func requireAOFBytes(t *testing.T, want, got []byte) {
	t.Helper()
	if bytes.Equal(want, got) {
		return
	}
	i := 0
	for i < len(want) && i < len(got) && want[i] == got[i] {
		i++
	}
	t.Fatalf("first difference at byte %d: want[%d:]=% x (length %d), got[%d:]=% x (length %d)",
		i, i, want[i:], len(want), i, got[i:], len(got))
}
