package proto

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestScanSliceConversions(t *testing.T) {
	t.Run("append_values", func(t *testing.T) {
		input := []string{"2", "-1"}
		dst := make([]int, 1, 2)
		dst[0] = 9
		require.NoError(t, ScanSlice(input, &dst))
		require.Equal(t, []int{9, 2, -1}, dst)

		var empty []int
		require.NoError(t, ScanSlice(input, &empty))
		require.Equal(t, []int{2, -1}, empty)

		var signed []int8
		require.NoError(t, ScanSlice([]string{"-128"}, &signed))
		require.Equal(t, []int8{-128}, signed)

		var unsigned []uint8
		require.NoError(t, ScanSlice([]string{"0", "255"}, &unsigned))
		require.Equal(t, []uint8{0, 255}, unsigned)

		var floats []float64
		require.NoError(t, ScanSlice([]string{"2.5", "-1"}, &floats))
		require.Equal(t, []float64{2.5, -1}, floats)
	})

	t.Run("allocate_pointer_elements", func(t *testing.T) {
		retained := 99
		slots := []*int{&retained, nil}
		dst := slots[:0]
		require.NoError(t, ScanSlice([]string{"3", "4", "5"}, &dst))
		require.Len(t, dst, 3)
		require.Same(t, &retained, dst[0])
		require.NotNil(t, dst[1])
		require.NotNil(t, dst[2])
		require.Same(t, slots[1], dst[1])
		require.NotSame(t, dst[0], dst[1])
		require.NotSame(t, dst[0], dst[2])
		require.NotSame(t, dst[1], dst[2])
		for i, want := range []int{3, 4, 5} {
			require.Equal(t, want, *dst[i], "element %d", i)
		}
	})

	t.Run("conversion_error_index", func(t *testing.T) {
		checkScanSliceError(t, []string{"2", "bad", "3"}, []int{2}, strconv.ErrSyntax)
		checkScanSliceError(t, []string{"127", "128"}, []int8{127}, strconv.ErrRange)
		checkScanSliceError(t, []string{"256"}, []uint8{}, strconv.ErrRange)
	})

	t.Run("invalid_destination", func(t *testing.T) {
		for _, tc := range []struct {
			dst  interface{}
			want string
		}{
			{nil, "ScanSlice(nil)"},
			{[]int{}, "non-pointer"},
			{new(int), "non-slice"},
		} {
			err := ScanSlice([]string{"2"}, tc.dst)
			require.ErrorContains(t, err, tc.want, "destination %T", tc.dst)
		}
	})
}

func checkScanSliceError[T any](t *testing.T, input []string, prefix []T, cause error) {
	t.Helper()
	var dst []T
	err := ScanSlice(input, &dst)
	t.Logf("input=%q destination=%T result=%v length=%d error=%v", input, dst, dst, len(dst), err)
	index := len(prefix)
	require.ErrorIs(t, err, cause)
	require.ErrorContains(t, err, "index="+strconv.Itoa(index)+" ")
	require.ErrorContains(t, err, strconv.Quote(input[index]))
	require.Len(t, dst, index+1)
	require.Equal(t, prefix, dst[:index])
}
