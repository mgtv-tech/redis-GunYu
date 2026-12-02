package common

import (
	"github.com/stretchr/testify/require"
	"testing"
)

func TestRedirectReplyKeepsRoutingErrorsDistinct(t *testing.T) {
	for _, tc := range []struct {
		reply interface{}
		err   error
	}{
		{"OK", nil}, {int64(3), nil}, {RedisError("ERR no such key"), nil},
		{RedisError("ASK 42 target"), ErrAsk}, {RedisError("MOVED 42 target"), ErrMove},
		{RedisError("ECONNTIMEOUT upstream"), ErrConnTimeout},
	} {
		v, err := HandleReply(tc.reply)
		require.ErrorIs(t, err, tc.err)
		if tc.err == nil {
			require.Equal(t, tc.reply, v)
		} else {
			require.Nil(t, v)
		}
	}
}

func TestTransactionEnvelopeRejectsMissingAndNestedReplies(t *testing.T) {
	inner := RedisError("WRONGTYPE value")
	for _, tc := range []struct {
		values []interface{}
		where  string
	}{
		{nil, "reply count"}, {[]interface{}{int64(1), "QUEUED", []interface{}{1}}, "MULTI"},
		{[]interface{}{"OK", "QUEUED", "OK"}, "EXEC reply type"},
		{[]interface{}{"OK", "QUEUED", []interface{}{[]interface{}{nil, inner}}}, "exec[0]"},
	} {
		err := CheckTxnRepliesError(tc.values, 1)
		require.ErrorContains(t, err, tc.where)
		if tc.where == "exec[0]" {
			require.ErrorIs(t, err, inner)
		}
	}
}
