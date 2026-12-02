package store

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/mgtv-tech/redis-GunYu/config"
)

func TestDiskRdbPublicationAfterReopen(t *testing.T) {
	const (
		runID  = "r1"
		offset = 100
		size   = 4
		name   = "100_4.rdb"
	)
	open := func(t *testing.T, base string) *Storer {
		t.Helper()
		s := NewStorer("t", base, 1<<20, 4096, config.FlushPolicy{})
		t.Cleanup(func() { _ = s.Close() })
		if err := s.SetRunId(runID); err != nil {
			t.Fatalf("SetRunId(%q): %v", runID, err)
		}
		return s
	}
	checkReopen := func(t *testing.T, base string, wantOffset, wantSize int64) {
		t.Helper()
		s := open(t, base)
		gotOffset, gotSize := s.GetRdb()
		t.Logf("reopened GetRdb() = (%d, %d)", gotOffset, gotSize)
		if gotOffset != wantOffset || gotSize != wantSize {
			t.Errorf("reopened GetRdb() = (%d, %d), want (%d, %d)", gotOffset, gotSize, wantOffset, wantSize)
		}
	}

	for _, tc := range []struct {
		name      string
		input     string
		shortRead bool
	}{
		{name: "complete_write", input: "data"},
		{name: "short_read", input: "da", shortRead: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := t.TempDir()
			published := filepath.Join(base, runID, name)
			s := open(t, base)
			w, err := s.GetRdbWriter(bytes.NewReader([]byte(tc.input)), offset, size)
			if err != nil {
				t.Fatalf("GetRdbWriter(offset=%d, size=%d): %v", offset, size, err)
			}
			t.Cleanup(func() { _ = w.Close() })

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			w.Start()
			waitErr := w.Wait(ctx)
			t.Logf("input=%q declared size=%d Wait()=%v ctx.Err()=%v", tc.input, size, waitErr, ctx.Err())
			if err := ctx.Err(); err != nil {
				t.Fatalf("RDB writer did not finish within its deadline: %v", err)
			}

			wantOffset, wantSize := int64(offset), int64(size)
			if tc.shortRead {
				if !errors.Is(waitErr, io.EOF) && !errors.Is(waitErr, io.ErrUnexpectedEOF) {
					t.Errorf("short read: Wait()=%v, want EOF or unexpected EOF", waitErr)
				}
				if _, err := os.Stat(published); !errors.Is(err, os.ErrNotExist) {
					t.Errorf("short read published %s or lookup failed: %v", name, err)
				}
				wantOffset, wantSize = -1, -1
			} else {
				if waitErr != nil {
					t.Errorf("complete write: Wait()=%v, want nil", waitErr)
				}
				data, err := os.ReadFile(published)
				if err != nil || string(data) != tc.input {
					t.Errorf("read %s = %q, err=%v, want %q and nil error", name, data, err, tc.input)
				}
				if _, err := os.Stat(published + ".tmp"); !errors.Is(err, os.ErrNotExist) {
					t.Errorf("stat %s.tmp = %v, want file not found", name, err)
				}
			}
			if gotOffset, gotSize := s.GetRdb(); gotOffset != wantOffset || gotSize != wantSize {
				t.Errorf("live GetRdb() = (%d, %d), want (%d, %d)", gotOffset, gotSize, wantOffset, wantSize)
			}
			if err := s.Close(); err != nil {
				t.Fatalf("close original Storer: %v", err)
			}
			checkReopen(t, base, wantOffset, wantSize)
		})
	}

	t.Run("temporary_file_only", func(t *testing.T) {
		base := t.TempDir()
		runDir := filepath.Join(base, runID)
		if err := os.Mkdir(runDir, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(runDir, name+".tmp"), []byte("data"), 0600); err != nil {
			t.Fatal(err)
		}
		t.Logf("input file=%s/%s.tmp contents=%q", runID, name, "data")
		checkReopen(t, base, -1, -1)
	})

	t.Run("regular_file_blocks_writer_directory", func(t *testing.T) {
		parent := filepath.Join(t.TempDir(), "not-a-directory")
		if err := os.WriteFile(parent, []byte("data"), 0600); err != nil {
			t.Fatal(err)
		}
		w, err := NewRdbWriter("t", bytes.NewReader([]byte("data")), parent, offset, size)
		if w != nil {
			t.Cleanup(func() { _ = w.Close() })
		}
		t.Logf("NewRdbWriter with a regular file as the directory: err=%v", err)
		if err == nil || w != nil {
			t.Errorf("NewRdbWriter: returned writer=%t err=%v, want nil writer and an error", w != nil, err)
		}
	})
}
