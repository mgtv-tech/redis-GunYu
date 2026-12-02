package store

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/common"
)

func TestDiskAofGapAndVerification(t *testing.T) {
	t.Run("reopen_after_missing_middle_segment", func(t *testing.T) {
		base := t.TempDir()
		dir := filepath.Join(base, "r1")
		if err := os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
		writeTestAofSegment(t, dir, 100, "abc")
		writeTestAofSegment(t, dir, 103, "DEF")
		writeTestAofSegment(t, dir, 106, "789")
		if err := os.Remove(aofFilePath(dir, 103)); err != nil {
			t.Fatalf("remove middle segment: %v", err)
		}

		s := NewStorer("t", base, 1<<20, 4096, config.FlushPolicy{})
		defer s.Close()
		if err := s.SetRunId("r1"); err != nil {
			t.Fatalf("reopen r1: %v", err)
		}
		left, right := s.GetOffsetRange()
		t.Logf("removed 103.aof, reopened range=[%d,%d], want [106,109]", left, right)
		if left != 106 || right != 109 {
			t.Errorf("reopened range=[%d,%d], want [106,109]", left, right)
		}

		// B2 retains CRC-enabled GetReader coverage. Here Verify is exercised
		// separately so the CRC-open deadlock cannot block the gap assertions.
		rd, err := s.GetReader(102, false)
		t.Logf("GetReader(102,false) returned reader=%t, err=%v", rd != nil, err)
		if rd != nil {
			rd.Close()
			if rd.aof != nil {
				_ = rd.aof.Close()
			} else if rd.rdb != nil {
				_ = rd.rdb.Close()
			}
		}
		if rd != nil || !errors.Is(err, os.ErrNotExist) {
			t.Errorf("GetReader(102,false) returned reader=%t, err=%v, want nil reader and file not found", rd != nil, err)
		}
		checkDiskAofResume(t, s, 106, "789", false)
	})

	t.Run("verify_segment_files", func(t *testing.T) {
		dir := t.TempDir()
		original := aofFilePath(dir, 106)
		writeTestAofSegment(t, dir, 106, "789")
		valid, err := os.ReadFile(original)
		if err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct {
			name          string
			damage        func([]byte) []byte
			wantSize      int
			readableRange string
		}{
			{name: "valid", wantSize: headerSize + 3, readableRange: "[106,109]"},
			{
				name: "short_header", wantSize: 3, readableRange: "none",
				damage: func(p []byte) []byte { return p[:3] },
			},
			{
				name: "truncated_payload", wantSize: headerSize + 2, readableRange: "none",
				damage: func(p []byte) []byte { return p[:len(p)-1] },
			},
			{
				name: "flipped_payload_byte", wantSize: headerSize + 3, readableRange: "none",
				damage: func(p []byte) []byte {
					p[len(p)-1] ^= 1
					return p
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				path := original
				if tc.damage != nil {
					path = aofFilePath(t.TempDir(), 106)
					damaged := tc.damage(append([]byte(nil), valid...))
					if err := os.WriteFile(path, damaged, 0600); err != nil {
						t.Fatal(err)
					}
				}
				info, err := os.Stat(path)
				if err != nil {
					t.Fatal(err)
				}
				t.Logf("file=%s size=%d, expected readable range after verification=%s", filepath.Base(path), info.Size(), tc.readableRange)
				if info.Size() != int64(tc.wantSize) {
					t.Fatalf("file size=%d, want %d", info.Size(), tc.wantSize)
				}
				rd, err := NewAofReader(path)
				if err != nil {
					t.Fatalf("NewAofReader: %v", err)
				}
				verifyErr := rd.Verify()
				if err := rd.Close(); err != nil {
					t.Errorf("Close: %v", err)
				}
				t.Logf("Verify()=%v", verifyErr)
				if tc.damage == nil {
					if verifyErr != nil {
						t.Errorf("Verify()=%v, want nil", verifyErr)
					}
				} else if !errors.Is(verifyErr, common.ErrCorrupted) {
					t.Errorf("Verify()=%v, want ErrCorrupted", verifyErr)
				}
			})
		}
	})
}
