// Package workload contains write semantics shared by the two workload CLIs.
package workload

import (
	"errors"
	"net"
	"strings"
)

// CanRetryWrite is called for transient transport failures. A failed dial
// precedes dispatch. With a lost reply, only repeat known idempotent forms.
func CanRetryWrite(cmd string, args []interface{}, err error) bool {
	var transport *net.OpError
	if errors.As(err, &transport) && transport.Op == "dial" {
		return true
	}
	switch strings.ToUpper(cmd) {
	case "SET":
		return len(args) == 2
	case "HSET", "SADD", "DEL", "PERSIST":
		return true
	default:
		return false
	}
}
