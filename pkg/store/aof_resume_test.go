package store

import (
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/mgtv-tech/redis-GunYu/config"
	usync "github.com/mgtv-tech/redis-GunYu/pkg/sync"
)

func writeTestAofSegment(t *testing.T, dir string, offset int64, payload string) {
	t.Helper()
	w, err := NewAofRotater("t", dir, offset, 4096, config.FlushPolicy{})
	if err != nil {
		t.Fatalf("open segment at %d: %v", offset, err)
	}
	writeErr := w.write([]byte(payload))
	closeErr := w.close()
	if err := errors.Join(writeErr, closeErr); err != nil {
		t.Fatalf("write and close segment at %d with %q: %v", offset, payload, err)
	}
}

func TestDiskAofResumeAcrossSegments(t *testing.T) {
	const runID = "r1"
	const logSize = headerSize + 2 // Each three-byte chunk rotates the current segment.
	open := func(t *testing.T, base string) *Storer {
		t.Helper()
		s := NewStorer("t", base, 1<<20, logSize, config.FlushPolicy{})
		if err := s.SetRunId(runID); err != nil {
			_ = s.Close()
			t.Fatalf("SetRunId(%q): %v", runID, err)
		}
		return s
	}
	offsets := []struct {
		offset int64
		want   string
	}{
		{100, "abcDEF789"}, {102, "cDEF789"}, {103, "DEF789"}, {106, "789"}, {108, "9"},
		{109, ""}, // Open at the right endpoint without starting a tail read.
	}
	const childBase = "REDIS_GUNYU_B2_CHILD_BASE"
	const childOffset = "REDIS_GUNYU_B2_CHILD_OFFSET"
	if base, child := os.LookupEnv(childBase); child {
		s := open(t, base)
		defer s.Close()
		offset := os.Getenv(childOffset)
		for _, tc := range offsets {
			if strconv.FormatInt(tc.offset, 10) == offset {
				checkDiskAofResume(t, s, tc.offset, tc.want, true)
				checkDiskAofResume(t, s, tc.offset, tc.want, false)
				return
			}
		}
		t.Fatalf("unexpected child offset %q", offset)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []struct {
		name    string
		prepare func(*testing.T, string)
	}{
		{
			name: "prebuilt_segments",
			prepare: func(t *testing.T, base string) {
				dir := filepath.Join(base, runID)
				if err := os.Mkdir(dir, 0700); err != nil {
					t.Fatal(err)
				}
				writeTestAofSegment(t, dir, 100, "abc")
				writeTestAofSegment(t, dir, 103, "DEF")
				writeTestAofSegment(t, dir, 106, "789")
			},
		},
		{
			name: "writer_rotation",
			prepare: func(t *testing.T, base string) {
				s := open(t, base)
				defer s.Close()
				source := io.MultiReader(strings.NewReader("abc"), strings.NewReader("DEF"), strings.NewReader("789"))
				w, err := s.GetAofWritter(source, 100)
				if err != nil {
					t.Fatalf("GetAofWritter(100): %v", err)
				}
				defer w.Close()
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				w.Start()
				err = w.Wait(ctx)
				t.Logf("writer input=%q chunks=[abc DEF 789], Wait()=%v, Right()=%d", "abcDEF789", err, w.Right())
				if ctx.Err() != nil {
					t.Fatalf("writer did not finish: %v", ctx.Err())
				}
				if err != nil && !errors.Is(err, io.EOF) {
					t.Errorf("writer Wait()=%v, want nil or EOF", err)
				}
				if got := w.Right(); got != 109 {
					t.Errorf("writer Right()=%d, want 109", got)
				}
			},
		},
	} {
		t.Run(mode.name, func(t *testing.T) {
			base := t.TempDir()
			mode.prepare(t, base)
			paths, err := filepath.Glob(filepath.Join(base, runID, "*.aof"))
			if err != nil {
				t.Fatal(err)
			}
			var names []string
			for _, path := range paths {
				names = append(names, filepath.Base(path))
			}
			t.Logf("persisted AOF segments: %v", names)
			if want := []string{"100.aof", "103.aof", "106.aof"}; !reflect.DeepEqual(names, want) {
				t.Errorf("persisted AOF segments=%v, want %v", names, want)
			}

			s := open(t, base)
			defer s.Close()
			left, right := s.GetOffsetRange()
			t.Logf("reopened run ID=%q range=(%d,%d)", s.RunId(), left, right)
			if s.RunId() != runID || left != 100 || right != 109 {
				t.Errorf("reopened run ID=%q range=(%d,%d), want %q and (100,109)", s.RunId(), left, right, runID)
			}

			for _, tc := range offsets {
				offset := strconv.FormatInt(tc.offset, 10)
				t.Run("offset_"+offset, func(t *testing.T) {
					// GetReader has no cancellation API. Isolate a blocked open so
					// a single offset cannot prevent the remaining inputs from running.
					ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
					defer cancel()
					cmd := exec.CommandContext(ctx, exe, "-test.run=^TestDiskAofResumeAcrossSegments$", "-test.v", "-test.timeout=2s")
					cmd.Env = append(cmd.Environ(), childBase+"="+base, childOffset+"="+offset)
					output, err := cmd.CombinedOutput()
					if err != nil {
						t.Errorf("GetReader(%s,true) child failed or timed out, want successful AOF resume: %v\n%s", offset, err, output)
						t.Log("diagnostic read with CRC disabled")
						checkDiskAofResume(t, s, tc.offset, tc.want, false)
					}
				})
			}

			t.Run("offset_110", func(t *testing.T) {
				rd, err := s.GetReader(110, true)
				if rd != nil {
					defer rd.Close()
					if rd.aof != nil {
						defer rd.aof.Close()
					} else if rd.rdb != nil {
						defer rd.rdb.Close()
					}
				}
				t.Logf("GetReader(110,true) returned reader=%t, err=%v", rd != nil, err)
				if err == nil || rd != nil {
					t.Errorf("GetReader(110,true) returned reader=%t, err=%v, want nil reader and an error", rd != nil, err)
				}
			})
		})
	}
}

func checkDiskAofResume(t *testing.T, s *Storer, offset int64, want string, verifyCRC bool) {
	t.Helper()
	t.Logf("opening GetReader(%d,%t), want suffix %q", offset, verifyCRC, want)
	rd, err := s.GetReader(offset, verifyCRC)
	if err != nil || rd == nil {
		t.Fatalf("GetReader(%d,%t) returned reader=%t, err=%v", offset, verifyCRC, rd != nil, err)
	}
	wait := usync.NewWaitCloser(nil)
	defer func() {
		rd.Close()
		wait.Close(nil)
		wait.WgWait()
		if rd.aof != nil {
			_ = rd.aof.Close()
			<-rd.aof.wait.Done()
		} else if rd.rdb != nil {
			_ = rd.rdb.Close()
		}
	}()
	if !rd.IsAof() || rd.Left() != offset {
		t.Fatalf("IsAof()=%t Left()=%d, want true and %d", rd.IsAof(), rd.Left(), offset)
	}
	if want == "" {
		t.Logf("opened AOF at right endpoint %d", offset)
		return
	}
	rd.Start(wait)
	type readResult struct {
		data string
		err  error
	}
	result := make(chan readResult, 1)
	go func() {
		buf := make([]byte, len(want))
		n, err := io.ReadFull(rd.IoReader(), buf)
		result <- readResult{string(buf[:n]), err}
	}()
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	select {
	case got := <-result:
		t.Logf("offset=%d read=%q err=%v", offset, got.data, got.err)
		if got.err != nil || got.data != want {
			t.Errorf("read=%q err=%v, want %q and nil error", got.data, got.err, want)
		}
	case <-timer.C:
		rd.Close() // Unblock ReadFull before joining it.
		got := <-result
		t.Fatalf("read timed out at offset %d: read=%q err=%v, want %q", offset, got.data, got.err, want)
	}
}
