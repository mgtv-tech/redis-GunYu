package rdb

import (
	"bytes"
	"fmt"
	"io"
	"math"
	"strings"
	"testing"

	"github.com/mgtv-tech/redis-GunYu/pkg/util"
	"github.com/stretchr/testify/require"
)

func TestLegacyHashPreservesExpiryAndFieldPadding(t *testing.T) {
	// Redis zipmap stores a free-byte count after each value length.
	zm := []byte{2, 1, 'x', 1, 2, '1', 0, 0, 1, 'y', 1, 0, '2', 255}
	data := []byte{RdbFlagSelectDB, 3, RdbFlagExpiry, 42, 0, 0, 0, RdbFlagFreq, 7, RdbFlagIdle, 5, RdbTypeHashZipmap, 1, 'h', byte(len(zm))}
	data = append(data, zm...)
	data = append(data, RdbFlagEOF)
	l := NewLoader(bytes.NewReader(data))
	entry, err := l.Next()
	require.NoError(t, err)
	require.Equal(t, 3, entry.DB)
	require.EqualValues(t, 42000, entry.ExpireAt)
	require.EqualValues(t, 7, entry.Freq)
	require.EqualValues(t, 5, entry.IdleTime)
	var rows [][]string
	entry.ObjectParser.ExecCmd(func(cmd string, args ...interface{}) error {
		row := []string{cmd}
		for _, v := range args {
			row = append(row, string(v.([]byte)))
		}
		rows = append(rows, row)
		return nil
	})
	require.Equal(t, [][]string{{"HSET", "h", "x", "1"}, {"HSET", "h", "y", "2"}}, rows)
	next, err := l.Next()
	require.NoError(t, err)
	require.Nil(t, next)
	rd := NewRdbReader(bytes.NewReader(nil))
	fields := util.NewSliceBuffer(zm[1:])
	require.Equal(t, 4, rd.CountZipmapItemsP(fields))
	require.Equal(t, []byte("x"), rd.ReadZipmapItem(fields, false))
	require.Nil(t, rd.ReadZipmapItem(util.NewSliceBuffer([]byte{255}), false))
}

func TestLegacyScoresAndTruncatedBinaryNumbers(t *testing.T) {
	reader := func(b ...byte) *RdbReader { return NewRdbReader(bytes.NewReader(b)) }
	for _, tc := range []struct {
		tag  byte
		sign int
	}{{254, 1}, {255, -1}} {
		v, err := reader(tc.tag).ReadFloat()
		require.NoError(t, err)
		require.True(t, math.IsInf(v, tc.sign))
	}
	v, err := reader(253).ReadFloat()
	require.NoError(t, err)
	require.True(t, math.IsNaN(v))
	v, err = reader(4, '-', '2', '.', '5').ReadFloat()
	require.NoError(t, err)
	require.Equal(t, -2.5, v)
	_, err = reader(3, '1').ReadFloat()
	require.ErrorIs(t, err, io.EOF)
	_, err = reader().ReadFloat()
	require.ErrorIs(t, err, io.EOF)
	_, err = reader(0).ReadDouble()
	require.ErrorIs(t, err, io.EOF)
	_, err = reader(0).ReadBinaryFloat()
	require.ErrorIs(t, err, io.EOF)
	_, err = reader(0xc0).ReadLength()
	require.Error(t, err)
	_, err = reader(0xc0).ReadLength64()
	require.Error(t, err)
	require.Panics(t, func() { reader(0xc0).ReadLength64P() })
}

func TestSnapshotEntryDumpMatchesLegacyWireRepresentation(t *testing.T) {
	for _, hdr := range []string{"OTHER0010", "REDIS0xx9"} {
		require.Error(t, NewLoader(strings.NewReader(hdr)).Header())
	}
	data := []byte{RdbFlagSelectDB, 3, RdbTypeString, 1, 'k', 1, '7', RdbFlagEOF}
	e, err := NewLoader(bytes.NewReader(data)).Next()
	require.NoError(t, err)
	raw := &BinEntry{Type: RdbTypeString, value: []byte{1, '7'}}
	require.Equal(t, []byte("7"), e.Value())
	require.Equal(t, []byte{1, '7'}, raw.Value())
	for _, entry := range []*BinEntry{e, raw} {
		require.True(t, entry.CanRestore())
		require.True(t, entry.FirstBin())

		dump := entry.DumpValue()
		require.Equal(t, CreateValueDump(RdbTypeString, raw.Value()), dump)
	}
	require.False(t, e.ObjectParser.IsSplited())
	require.EqualValues(t, 3, e.DB)
	for _, key := range []string{"lua", "redis-ver"} {
		data := append([]byte{RdbFlagAUX, byte(len(key))}, []byte(key)...)
		data = append(data, 1, '7')
		entry, err := NewLoader(bytes.NewReader(data)).Next()
		require.NoError(t, err)
		var calls int
		entry.ObjectParser.ExecCmd(func(cmd string, args ...interface{}) error {
			calls++
			require.Equal(t, "script", cmd)
			require.Equal(t, []interface{}{"load", []byte("7")}, args)
			return nil
		})
		if key == "lua" {
			require.Equal(t, 1, calls)
		} else {
			require.Zero(t, calls)
		}
	}
}
func TestSnapshotRejectsMalformedCompactObjectsBeforeWrites(t *testing.T) {
	for _, tc := range []struct {
		rtype  byte
		value  []byte
		reason string
	}{
		{RdbTypeHashListpack, []byte{9, 9, 0, 0, 0, 1, 0, 12, 1, 255}, "not even"},
		{RdbTypeZSetListpack, []byte{9, 9, 0, 0, 0, 1, 0, 12, 1, 255}, "not even"},
		{RdbTypeSetIntset, []byte{8, 3, 0, 0, 0, 1, 0, 0, 0}, "intset encoding"},
	} {
		body := append([]byte{tc.rtype, 1, 'k'}, tc.value...)
		entry, err := NewLoader(bytes.NewReader(body)).Next()
		require.NoError(t, err)
		func() {
			defer func() { require.Contains(t, fmt.Sprint(recover()), tc.reason) }()
			entry.ObjectParser.ExecCmd(func(string, ...interface{}) error { t.Fatal("malformed object emitted a write"); return nil })
		}()
	}
}
