package errors

import (
	"errors"
	"io"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTracedReadErrorPreservesCauseAndFailedValue(t *testing.T) {
	require.Nil(t, WithStack(nil))
	err := Errorf("reading offset 42: %w", io.ErrUnexpectedEOF)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.ErrorContains(t, err, "reading offset 42")
	var trace *TracedError
	require.True(t, errors.As(err, &trace))
	require.NotEmpty(t, trace.Stack.Frames)
	v := NewValueError(42, err)
	require.Same(t, v, ToValueError(v))
	require.Equal(t, 42, v.Value)
	require.ErrorContains(t, v, "unexpected EOF")
	require.Nil(t, ToValueError(io.EOF))
}
