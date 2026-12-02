package digest

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRedisCRC64KnownVectorAndReset(t *testing.T) {
	const want uint64 = 0xe9c6d914c4b8d9ca
	crc := New()
	n, err := crc.Write([]byte("1234"))
	require.NoError(t, err)
	require.Equal(t, 4, n)
	n, err = crc.Write([]byte("56789"))
	require.NoError(t, err)
	require.Equal(t, 5, n)

	require.Equal(t, want, crc.Sum64())
	require.Equal(t, []byte{0xaa, 0xca, 0xd9, 0xb8, 0xc4, 0x14, 0xd9, 0xc6, 0xe9}, crc.Sum([]byte{0xaa}))
	crc.Reset()
	require.Zero(t, crc.Sum64())

	n, err = crc.Write([]byte("123456789"))
	require.NoError(t, err)
	require.Equal(t, 9, n)
	require.Equal(t, want, crc.Sum64())
}
