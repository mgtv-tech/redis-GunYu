package rdb

import (
	"io"
	"os"
	"testing"
)

func TestParseRdbVersionFromNonzeroPosition(t *testing.T) {
	valid := []byte("REDIS0011\xfa\x09redis-ver\x057.4.1")
	badSignature := append([]byte(nil), valid...)
	copy(badSignature, "WRONG")
	for _, tc := range []struct {
		name        string
		payload     []byte
		wantVersion string
	}{
		{name: "nonzero_position", payload: valid, wantVersion: "7.4.1"},
		{name: "nil_file"},
		{name: "wrong_signature", payload: badSignature},
		{name: "truncated_version_value", payload: valid[:len(valid)-1]},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const startPos = 3
			var f *os.File
			if tc.payload != nil {
				var err error
				f, err = os.CreateTemp(t.TempDir(), "version-*.rdb")
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = f.Close() })
				if _, err := f.Write(tc.payload); err != nil {
					t.Fatal(err)
				}
				if _, err := f.Seek(startPos, io.SeekStart); err != nil {
					t.Fatal(err)
				}
			}

			version, err := ParseRdbVersion(f)
			t.Logf("input=%x version=%q err=%v", tc.payload, version, err)
			if tc.wantVersion == "" {
				if err == nil {
					t.Error("expected version probe to return an error")
				}
				return
			}
			if err != nil || version != tc.wantVersion {
				t.Errorf("version=%q err=%v, want %q and nil error", version, err, tc.wantVersion)
			}
			pos, err := f.Seek(0, io.SeekCurrent)
			if err != nil || pos != startPos {
				t.Errorf("file position=%d err=%v, want %d and nil error", pos, err, startPos)
			}
		})
	}
}
