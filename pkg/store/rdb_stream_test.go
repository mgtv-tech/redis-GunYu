package store

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/common"
	"github.com/mgtv-tech/redis-GunYu/pkg/digest"
	usync "github.com/mgtv-tech/redis-GunYu/pkg/sync"
	"github.com/stretchr/testify/require"
)

func TestStoredRDBReadAfterRestart(t *testing.T) {
	const offset = 12000
	dir := t.TempDir()
	open := func() *Storer { return NewStorer(t.Name(), dir, 1<<20, 1<<16, config.FlushPolicy{}) }
	// A valid RDB with a two-byte length and a value larger than the reader's buffer.
	payload := append([]byte("REDIS0011"), 0, 1, 'k', 0x63, 0x28)
	payload = append(payload, bytes.Repeat([]byte("a\x00"), 4500)...)
	payload = append(payload, 0xff)
	crc := digest.New()
	_, err := crc.Write(payload)
	require.NoError(t, err)
	payload = binary.LittleEndian.AppendUint64(payload, crc.Sum64())
	size := int64(len(payload))
	s := open()
	require.NoError(t, s.SetRunId("source"))
	writer, err := s.GetRdbWriter(bytes.NewReader(payload), offset, size)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	writer.Start()
	require.NoError(t, writer.Wait(ctx))
	require.NoError(t, ctx.Err())
	require.NoError(t, writer.Close())
	require.NoError(t, s.Close())

	s = open()
	defer s.Close()
	pos, err := s.VerifyRunId([]string{"?", "absent", "source"})
	require.NoError(t, err)
	require.EqualValues(t, offset, pos)
	rd, err := s.GetReader(offset-size, true)
	require.NoError(t, err)
	require.False(t, rd.IsAof())
	require.Equal(t, "source", rd.RunId())
	require.EqualValues(t, offset, rd.Left())
	require.Equal(t, size, rd.Size())
	wait := usync.NewWaitCloser(nil)
	defer func() { wait.Close(nil); rd.Close(); wait.WgWait() }()
	rd.Start(wait)
	data := make([]byte, size)
	_, err = io.ReadFull(rd.IoReader(), data)
	require.NoError(t, err)
	require.Equal(t, payload, data)
	_, err = rd.IoReader().ReadByte()
	require.ErrorIs(t, err, io.EOF)
	wait.WgWait()
	// A flipped data byte must be detected when reopening, before any replay.
	path := filepath.Join(dir, "source", fmt.Sprintf("%d_%d.rdb", offset, size))
	payload[40] ^= 1
	require.NoError(t, os.WriteFile(path, payload, 0600))
	_, err = s.GetReader(offset-size, true)
	require.ErrorIs(t, err, common.ErrCorrupted)
	_, err = s.GetReader(offset+1, true)
	require.ErrorIs(t, err, os.ErrNotExist)
}
