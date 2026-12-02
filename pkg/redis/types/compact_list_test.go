package types

import (
	"strings"
	"testing"
)

func TestListpackAndZiplistKnownValues(t *testing.T) {
	short := strings.Repeat("s", 63)
	long := strings.Repeat("L", 64)

	// Listpack layout: total bytes, element count, entries with backlen, EOF.
	smallListpack := []byte{0x0c, 0, 0, 0, 2, 0, 0x2a, 1, 0x81, 'x', 2, 0xff}
	// The entries are a signed 13-bit -42, a 6-bit string length, and a
	// 12-bit string length. The backlen bytes are 2, 64, and 66 respectively.
	boundaryListpack := []byte{0x8e, 0, 0, 0, 3, 0, 0xdf, 0xd6, 2, 0xbf}
	boundaryListpack = append(boundaryListpack, short...)
	boundaryListpack = append(boundaryListpack, 64, 0xe0, 0x40)
	boundaryListpack = append(boundaryListpack, long...)
	boundaryListpack = append(boundaryListpack, 66, 0xff)

	// Ziplist layout: total bytes, tail offset, element count, entries with
	// previous-entry length, EOF. The small entries are "x" and immediate 1.
	smallZiplist := []byte{0x10, 0, 0, 0, 0x0d, 0, 0, 0, 2, 0, 0, 1, 'x', 3, 0xf2, 0xff}
	// The tail starts at offset 78. Entries encode int8 -42 and strings
	// with 6-bit and 14-bit lengths. Their prevlen bytes are 0, 3, and 65.
	boundaryZiplist := []byte{0x92, 0, 0, 0, 0x4e, 0, 0, 0, 3, 0, 0, 0xfe, 0xd6, 3, 0x3f}
	boundaryZiplist = append(boundaryZiplist, short...)
	boundaryZiplist = append(boundaryZiplist, 65, 0x40, 0x40)
	boundaryZiplist = append(boundaryZiplist, long...)
	boundaryZiplist = append(boundaryZiplist, 0xff)

	for _, tc := range []struct {
		name     string
		payload  []byte
		want     []string
		listpack bool
	}{
		{name: "listpack_minimal", payload: smallListpack, want: []string{"42", "x"}, listpack: true},
		{name: "ziplist_minimal", payload: smallZiplist, want: []string{"x", "1"}},
		{name: "listpack_negative_and_length_boundary", payload: boundaryListpack, want: []string{"-42", short, long}, listpack: true},
		{name: "ziplist_negative_and_length_boundary", payload: boundaryZiplist, want: []string{"-42", short, long}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Logf("input=%x", tc.payload)
			var next func() []byte
			var end func()
			if tc.listpack {
				lp := NewListpack(tc.payload)
				if got := int(lp.NumElements()); got != len(tc.want) {
					t.Fatalf("NumElements()=%d, want %d", got, len(tc.want))
				}
				next = lp.Next
				end = lp.End
			} else {
				zl := NewZiplist(tc.payload)
				if got := zl.Length(); got != int64(len(tc.want)) {
					t.Fatalf("Length()=%d, want %d", got, len(tc.want))
				}
				next = zl.Next
				end = func() {
					if got := zl.Next(); got != nil {
						t.Fatalf("Next() at EOF=%q, want nil", got)
					}
				}
			}
			for i, want := range tc.want {
				if got := next(); string(got) != want {
					t.Fatalf("entry %d=%q, want %q", i+1, got, want)
				}
			}
			end()
		})
	}
}
