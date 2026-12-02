package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestGateCLIExitAndReports(t *testing.T) {
	const child = "GUNYU_GATE_CLI_CHILD"
	if os.Getenv(child) == "1" {
		for i, arg := range os.Args {
			if arg == "--" {
				os.Args = append([]string{os.Args[0]}, os.Args[i+1:]...)
				flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
				main()
				return
			}
		}
		t.Fatal("missing CLI argument separator")
	}

	const run = `{"Action":"run","Package":"p","Test":"TestX"}` + "\n"
	const pass = `{"Action":"pass","Package":"p","Test":"TestX"}` + "\n"
	const skip = `{"Action":"skip","Package":"p","Test":"TestX"}` + "\n"
	const pkgPass = `{"Action":"pass","Package":"p"}` + "\n"

	for _, tc := range []struct {
		name, input string
		exit        int
	}{
		{"pass", run + pass + pkgPass, 0},
		{"zero_tests", pkgPass, 1},
		{"skipped_test", run + skip + pkgPass, 1},
		{"malformed_json", "{\n", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			input := filepath.Join(dir, "input.jsonl")
			jsonOutput := filepath.Join(dir, "gate.json")
			markdownOutput := filepath.Join(dir, "gate.md")
			require.NoError(t, os.WriteFile(input, []byte(tc.input), 0600))

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestGateCLIExitAndReports$", "--",
				"-require-package", "p", "-require-test", "TestX", "-input", input,
				"-json-output", jsonOutput, "-markdown-output", markdownOutput)
			cmd.Env = append(os.Environ(), child+"=1")
			var stdout, stderr bytes.Buffer
			cmd.Stdout, cmd.Stderr = &stdout, &stderr
			err := cmd.Run()
			require.NoError(t, ctx.Err(), "CLI subprocess timed out")
			if tc.exit == 0 {
				require.NoError(t, err, "stdout=%s stderr=%s", &stdout, &stderr)
			} else {
				var exitErr *exec.ExitError
				require.ErrorAs(t, err, &exitErr, "stdout=%s stderr=%s", &stdout, &stderr)
				require.Equal(t, tc.exit, exitErr.ExitCode(), "stdout=%s stderr=%s", &stdout, &stderr)
			}
			if tc.exit == 2 {
				require.Contains(t, stderr.String(), "decode line")
				return
			}

			raw, err := os.ReadFile(jsonOutput)
			require.NoError(t, err)
			var result gateResult
			require.NoError(t, json.Unmarshal(raw, &result))
			require.Equal(t, "pass", result.Packages["p"])
			markdown, err := os.ReadFile(markdownOutput)
			require.NoError(t, err)
			switch tc.name {
			case "pass":
				require.Equal(t, "pass", result.Tests["p:TestX"])
				require.Contains(t, string(markdown), "Status: PASS")
			case "zero_tests":
				require.Contains(t, result.Missing, "test:TestX")
				require.Empty(t, result.Tests)
				require.Contains(t, string(markdown), "Status: FAIL")
			case "skipped_test":
				require.Contains(t, result.Skipped, "p:TestX")
				require.Contains(t, string(markdown), "Status: FAIL")
			}
		})
	}
}
