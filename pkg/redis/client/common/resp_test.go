package common

import (
	"errors"
	"strings"
	"testing"
)

func TestTxnRepliesDistinguishQueueAndExecErrors(t *testing.T) {
	tests := []struct {
		name    string
		replies []interface{}
		message string
		cause   RedisError
	}{
		{"success", []interface{}{"OK", "QUEUED", "QUEUED", []interface{}{int64(1), int64(2)}}, "", ""},
		{"queue_error", []interface{}{"OK", "QUEUED", RedisError("ERR queue"), RedisError("EXECABORT")}, "index=2", "ERR queue"},
		{"exec_abort", []interface{}{"OK", "QUEUED", "QUEUED", RedisError("EXECABORT")}, "EXECABORT", "EXECABORT"},
		{"exec_element_error", []interface{}{"OK", "QUEUED", "QUEUED", []interface{}{int64(1), RedisError("WRONGTYPE")}}, "exec[1]", "WRONGTYPE"},
		{"short_exec_array", []interface{}{"OK", "QUEUED", "QUEUED", []interface{}{int64(1)}}, "EXEC inner reply count: got=1 want=2", ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := CheckTxnRepliesError(tc.replies, 2)
			if tc.message == "" {
				if err != nil {
					t.Fatalf("CheckTxnRepliesError = %v, want nil", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.message) {
				t.Fatalf("CheckTxnRepliesError = %v, want message containing %q", err, tc.message)
			}
			if tc.cause != "" && !errors.Is(err, tc.cause) {
				t.Errorf("CheckTxnRepliesError = %v, want cause %q", err, tc.cause)
			}
		})
	}
}
