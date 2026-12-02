package version

import (
	"bytes"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBuildMetadataIdentifiesBinaryAndRevision(t *testing.T) {
	Init()
	var out bytes.Buffer
	printVersion(&out, "1.2", "abc123", "2025-01-02", "stable")
	require.Equal(t, "Version: 1.2\nBranch: stable\nCommitID: abc123\nBinary: "+os.Args[0]+"\nCompile date: 2025-01-02\n(version and date only valid if compiled with make)\n", out.String())
	for name, want := range map[string]string{"app.version": version, "app.date": date, "app.commit": commit, "app.branch": branch} {
		got, ok := os.LookupEnv(name)
		require.True(t, ok, name)
		require.Equal(t, want, got)
	}
}
