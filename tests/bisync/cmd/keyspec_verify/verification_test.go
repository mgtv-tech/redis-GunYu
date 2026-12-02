package main

import (
	"strings"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/stretchr/testify/require"
)

func TestVerifyScriptRoutingKeyOrder(t *testing.T) {
	sample := sampleCase{name: "script", cmd: "eval", args: []string{"return #KEYS", "2", "a{t}", "b{t}", "value"}}
	for _, tc := range []struct {
		name          string
		keys          []string
		responseError string
		strict        bool
		code          int
	}{
		{"same_order", []string{"a{t}", "b{t}"}, "", true, 0},
		{"reversed_order", []string{"b{t}", "a{t}"}, "", true, 1},
		{"missing_key", []string{"a{t}"}, "", true, 1},
		{"unavailable_optional", nil, "ERR Invalid command specified", false, 0},
		{"unavailable_required", nil, "ERR Invalid command specified", true, 1},
		{"discovery_denied", nil, "NOPERM command denied", false, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := miniredis.RunT(t)
			requests := make(chan []string, 1)
			s.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
				if !strings.EqualFold(cmd, "command") {
					return false
				}
				requests <- append([]string(nil), args...)
				if tc.responseError != "" {
					p.WriteError(tc.responseError)
				} else {
					p.WriteLen(len(tc.keys))
					for _, v := range tc.keys {
						p.WriteBulk(v)
					}
				}
				return true
			})
			require.Equal(t, tc.code, verifyAddr(s.Addr(), []sampleCase{sample}, tc.strict))
			select {
			case args := <-requests:
				require.Equal(t, append([]string{"getkeys", "eval"}, sample.args...), args)
			default:
				t.Fatal("missing COMMAND GETKEYS")
			}
		})
	}
}
