package util

import (
	"math/rand"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestConcurrentNodeSelectionIsRepeatable(t *testing.T) {
	const seed = 831
	safe := NewSafeRand(seed)
	ref := rand.New(rand.NewSource(seed))
	require.Equal(t, ref.Int63(), safe.Int63())
	require.Equal(t, ref.Int63n(7), safe.Int63n(7))
	require.Equal(t, ref.Uint32(), safe.Uint32())
	require.Equal(t, ref.Uint64(), safe.Uint64())
	require.Equal(t, ref.Float64(), safe.Float64())
	require.Equal(t, ref.Perm(7), safe.Perm(7))
	safe.Seed(seed)
	ref.Seed(seed)
	var wg sync.WaitGroup
	samples := make(chan int, 32)
	for i := 0; i < cap(samples); i++ {
		wg.Add(1)
		go func() { defer wg.Done(); samples <- safe.Intn(11) }()
	}
	wg.Wait()
	close(samples)
	got, want := make([]int, 11), make([]int, 11)
	for n := range samples {
		got[n]++
		want[ref.Intn(11)]++
	}
	require.Equal(t, want, got)
}

func TestVersionComparisonAtRequestedPrecision(t *testing.T) {
	for _, tc := range []struct {
		a, b      string
		precision VersionSemantic
		cmp       int
	}{
		{"7", "7.0.0", VersionPatch, 0}, {"8.0", "7.4.1", VersionMajor, 1}, {"7.0", "7.4", VersionMinor, -1}, {"7.4.1", "7.4.0", VersionMinor, 0}, {"7.4.1", "7.4", VersionPatch, 1},
	} {
		require.Equal(t, tc.cmp == 0, VersionEq(tc.a, tc.b, tc.precision))
		require.Equal(t, tc.cmp >= 0, VersionGE(tc.a, tc.b, tc.precision))
		require.Equal(t, tc.cmp <= 0, VersionLE(tc.a, tc.b, tc.precision))
	}
}
