package rdb

import (
	"bytes"
	"io"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestVersionProbeWithMissingAuxFields(t *testing.T) {
	for _, tc := range []struct{ body, want string }{
		{"RED", "unexpected EOF"}, {"REDIS0011", "unexpected end of file"},
		{"REDIS0011\xff", "version number not found"}, {"REDIS0011\xfa", "EOF"},
		{"REDIS0011\xfa\x04used", "version number not found"},
	} {
		f, err := os.CreateTemp(t.TempDir(), "snapshot")
		require.NoError(t, err)
		_, err = f.WriteString(tc.body)
		require.NoError(t, err)
		v, err := ParseRdbVersion(f)
		require.Empty(t, v)
		require.ErrorContains(t, err, tc.want)
		require.NoError(t, f.Close())
	}
}

func TestStringEncodingLengthBoundaries(t *testing.T) {
	for _, tc := range []struct {
		wire []byte
		want string
	}{
		{[]byte{0x80, 0, 0, 0, 3, 'a', 0, 'b'}, "a\x00b"},
		{[]byte{0xc3, 3, 2, 1, 'x', 'y'}, "xy"},
	} {
		r := NewRdbReader(bytes.NewReader(append(tc.wire, 1, 'z')))
		v, err := r.ReadString()
		require.NoError(t, err)
		require.Equal(t, tc.want, string(v))
		v, err = r.ReadString()
		require.NoError(t, err)
		require.Equal(t, "z", string(v))
	}
	for _, wire := range [][]byte{nil, {0x82}, {0xc4}, {0xc3}, {0xc3, 1}, {0xc3, 2, 1, 0}, {0xc3, 2, 2, 0, 'a'}, {0xc3, 1, 1, 0}} {
		_, err := NewRdbReader(bytes.NewReader(wire)).ReadString()
		require.Error(t, err, "wire=%x", wire)
	}
}

func TestModuleObjectRestoreOnly(t *testing.T) {
	body := []byte{RdbTypeModule2, 1, 'k', 1, rdbModuleOpcodeUint, 42, rdbModuleOpcodeString, 2, 0, 255, rdbModuleOpcodeEof, RdbFlagEOF}
	load := NewLoader(bytes.NewReader(buildRDBPayload(t, 9, body)))
	require.NoError(t, load.Header())
	entry, err := load.Next()
	require.NoError(t, err)
	require.NotNil(t, entry)
	p := entry.ObjectParser
	require.Equal(t, RdbObjectModule, p.Type())
	require.True(t, p.CanRestore())
	require.Equal(t, []byte("k"), entry.Key)
	dump := p.CreateValueDump()
	require.Equal(t, body[3:len(body)-1], dump[1:len(dump)-10])
	require.Equal(t, p.ValueDumpSize(), len(dump))
	require.Panics(t, func() {
		p.ExecCmd(func(string, ...interface{}) error { t.Fatal("unexpected command expansion"); return nil })
	})
	next, err := load.Next()
	require.NoError(t, err)
	require.Nil(t, next)
	require.NoError(t, load.Footer())
}

func TestFunctionReplayPolicyByTargetVersion(t *testing.T) {
	for _, tc := range []struct {
		version, policy, suffix string
		calls                   int
	}{
		{"6.2.0", "append", "", 0}, {"7.4.1", "flush", "FLUSH", 1}, {"7.4.1", "append", "", 1}, {"8.6.2", "replace", "REPLACE", 1},
	} {
		p, err := NewParser(RdbTypeFunction2, 10, tc.version, tc.policy)
		require.NoError(t, err)
		p.ReadBuffer(NewLoader(bytes.NewReader([]byte{3, 'l', 'i', 'b'})))
		calls := 0
		p.ExecCmd(func(cmd string, args ...interface{}) error {
			calls++
			require.Equal(t, "FUNCTION", cmd)
			want := []interface{}{"RESTORE", p.CreateValueDump()}
			if tc.suffix != "" {
				want = append(want, tc.suffix)
			}
			require.Equal(t, want, args)
			return nil
		})
		require.Equal(t, tc.calls, calls)
	}
}

func TestModuleScalarReadersRejectWrongOpcode(t *testing.T) {
	for _, tc := range []struct {
		opcode  byte
		payload []byte
		read    func(*RdbReader) (interface{}, error)
		want    interface{}
	}{
		{rdbModuleOpcodeUint, []byte{31}, func(r *RdbReader) (interface{}, error) { return r.moduleLoadUnsigned(RdbTypeModule2) }, uint64(31)},
		{rdbModuleOpcodeDouble, []byte{0, 0, 0, 0, 0, 0, 0xf8, 0x3f}, func(r *RdbReader) (interface{}, error) { return r.moduleLoadDouble(RdbTypeModule2) }, 1.5},
		{rdbModuleOpcodeString, []byte{2, 0, 255}, func(r *RdbReader) (interface{}, error) { return r.moduleLoadString(RdbTypeModule2) }, "\x00\xff"},
	} {
		v, err := tc.read(NewRdbReader(bytes.NewReader(append([]byte{tc.opcode}, tc.payload...))))
		require.NoError(t, err)
		require.Equal(t, tc.want, v)
		_, err = tc.read(NewRdbReader(bytes.NewReader([]byte{0})))
		require.ErrorContains(t, err, "opcode")
		_, err = tc.read(NewRdbReader(bytes.NewReader(nil)))
		require.ErrorIs(t, err, io.EOF)
	}
}
