package common

import (
	"fmt"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
)

func checkReplyConversion[T any](t *testing.T, convert func(interface{}, error) (T, error), input interface{}, want T) {
	t.Helper()
	got, err := convert(input, nil)
	require.NoError(t, err)
	require.Equal(t, want, got)
	var zero T
	for _, failure := range []struct {
		input     interface{}
		err, want error
	}{
		{nil, nil, ErrNil},
		{RedisError("WRONGTYPE"), nil, RedisError("WRONGTYPE")},
		{input, strconv.ErrSyntax, strconv.ErrSyntax},
	} {
		got, err = convert(failure.input, failure.err)
		require.ErrorIs(t, err, failure.want)
		require.Equal(t, zero, got)
	}
	got, err = convert(struct{}{}, nil)
	require.Error(t, err)
	require.Equal(t, zero, got)
}

func TestReplyConversions(t *testing.T) {
	checkReplyConversion(t, Int, int64(-17), -17)
	checkReplyConversion(t, Int, []byte("23"), 23)
	for _, v := range []interface{}{int64(-7), "-7", []byte("-7")} {
		checkReplyConversion(t, Int64, v, int64(-7))
	}
	checkReplyConversion(t, Float64, []byte("-0.25"), -0.25)
	for _, v := range []interface{}{"a\x00b", []byte("a\x00b")} {
		checkReplyConversion(t, String, v, "a\x00b")
		checkReplyConversion(t, Bytes, v, []byte("a\x00b"))
	}
	checkReplyConversion(t, Bool, int64(-2), true)
	checkReplyConversion(t, Bool, []byte("false"), false)
	checkReplyConversion(t, Values, []interface{}{nil, "v"}, []interface{}{nil, "v"})
	checkReplyConversion(t, Ints, []interface{}{[]byte("-2"), nil, int64(4)}, []int{-2, 0, 4})
	checkReplyConversion(t, Strings, []interface{}{[]byte("bin\x00"), nil, "v"}, []string{"bin\x00", "", "v"})
	checkReplyConversion(t, StringMap, []interface{}{[]byte("a"), "1"}, map[string]string{"a": "1"})
	_, err := Int64("9223372036854775808", nil)
	require.ErrorIs(t, err, strconv.ErrRange)
	_, err = Ints([]interface{}{[]byte("bad")}, nil)
	require.ErrorIs(t, err, strconv.ErrSyntax)
	_, err = Strings([]interface{}{int64(1)}, nil)
	require.Error(t, err)
	for _, items := range [][]interface{}{{"key"}, {"key", int64(1)}, {nil, "val"}} {
		_, err := StringMap(items, nil)
		require.Error(t, err)
	}
	require.NoError(t, StringIsOk("OK", nil))
	require.ErrorContains(t, StringIsOk("QUEUED", nil), "QUEUED")
	require.ErrorIs(t, StringIsOk(nil, nil), ErrNil)
}

func checkScan[T any](t *testing.T, input interface{}, want T) {
	t.Helper()
	var dst T
	tail, err := Scan([]interface{}{input, "tail"}, &dst)
	require.NoError(t, err)
	require.Equal(t, []interface{}{"tail"}, tail)
	require.Equal(t, want, dst)
}

func TestScanReplyFields(t *testing.T) {
	type label string
	type binary []byte
	for _, s := range []interface{}{"23", []byte("23")} {
		checkScan(t, s, 23)
		checkScan(t, s, int64(23))
		checkScan(t, s, "23")
		checkScan(t, s, []byte("23"))
		checkScan[interface{}](t, s, s)
	}
	checkScan(t, "true", true)
	checkScan(t, []byte("false"), false)
	checkScan(t, int64(0), false)
	checkScan(t, int64(19), 19)
	checkScan(t, int64(19), int64(19))
	checkScan[interface{}](t, int64(19), int64(19))
	checkScan(t, []byte("v"), label("v"))
	checkScan(t, []byte("b\x00"), binary("b\x00"))
	checkScan(t, []interface{}{[]byte("1.5"), []byte("-2")}, []float32{1.5, -2})
	checkScan(t, []interface{}{int64(0), []byte("true")}, []bool{false, true})
	checkScan(t, []interface{}{int64(-8), []byte("7")}, []int16{-8, 7})
	checkScan(t, []interface{}{int64(8), []byte("7")}, []uint16{8, 7})
	fields := []interface{}{[]byte("ok"), nil}
	checkScan(t, fields, fields)
	checkScan[interface{}](t, fields, fields)
	dst := make([]int, 1, 3)
	ptr := &dst[0]
	tail, err := Scan([]interface{}{[]interface{}{int64(2), int64(-5)}, nil, "skip", []byte("skip"), int64(9), fields, "last"}, &dst, &dst, nil, nil, nil, nil)
	require.NoError(t, err)
	require.Equal(t, []int{2, -5}, dst)
	require.Same(t, ptr, &dst[0])
	require.Equal(t, []interface{}{"last"}, tail)
}

func TestScanReplyFailureBoundaries(t *testing.T) {
	for _, tc := range []struct {
		src, dst interface{}
		cause    error
	}{
		{int64(128), new(int8), strconv.ErrRange}, {int64(-1), new(uint8), strconv.ErrRange}, {int64(256), new(uint8), strconv.ErrRange},
		{[]byte("256"), new(uint8), strconv.ErrRange}, {[]byte("x"), new(float32), strconv.ErrSyntax},
		{[]interface{}{int64(1), "x"}, new([]int16), nil},
		{[]byte("x"), new([]string), nil}, {[]byte("x"), new(struct{}), nil}, {int64(1), new(float32), nil},
		{"x", new(uint16), nil}, {[]interface{}{}, new(int), nil}, {true, new(int), nil},
		{[]byte("x"), 7, nil}, {int64(1), 7, nil}, {[]interface{}{}, 7, nil},
		{RedisError("ERR test"), new(string), RedisError("ERR test")},
	} {
		t.Run(fmt.Sprintf("%T_to_%T", tc.src, tc.dst), func(t *testing.T) {
			first, last := 0, 42
			tail, err := Scan([]interface{}{int64(3), tc.src, int64(7), "tail"}, &first, tc.dst, &last)
			require.Error(t, err)
			if tc.cause != nil {
				require.ErrorIs(t, err, tc.cause)
			}
			require.Equal(t, 3, first)
			require.Equal(t, 42, last)
			require.Equal(t, []interface{}{"tail"}, tail)
		})
	}
	n := 7
	tail, err := Scan(nil, &n)
	require.Error(t, err)
	require.Nil(t, tail)
	require.Equal(t, 7, n)
}
