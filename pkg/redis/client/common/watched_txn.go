package common

import (
	"bufio"
	"errors"
	"fmt"
	"strings"
)

// HashFieldWatch guards a native MULTI/EXEC on the connection which owns
// WATCH. The reservation lives in DB 0. BusinessDB is selected for MULTI.
type HashFieldWatch struct {
	Key, Field, Value string
	BusinessDB        int
}

func (w HashFieldWatch) Bind(batch CmdBatcher) error {
	b, ok := batch.(interface{ WatchHashField(HashFieldWatch) error })
	if !ok {
		return fmt.Errorf("transaction batcher %T cannot watch a replay reservation", batch)
	}
	return b.WatchHashField(w)
}

// ErrTxnNotExecuted is only returned when no business commands were sent or
// Redis explicitly aborted the entire transaction. A lost EXEC reply is ambiguous.
var ErrTxnNotExecuted = errors.New("business transaction not executed")

// TxnWire must exclusively own one physical connection for the entire call.
// Receive returns Redis errors as reply values and transport errors as errors.
type TxnWire struct {
	Reader  *bufio.Reader
	Send    func(string, ...interface{}) error
	Flush   func() error
	Receive func() (interface{}, error)
	Discard func()
}

func (wire TxnWire) exchange(cmds []Cmd) ([]interface{}, error) {
	for _, cmd := range cmds {
		if err := wire.Send(cmd.Cmd, cmd.Args...); err != nil {
			wire.Discard()
			return nil, err
		}
	}
	if err := wire.Flush(); err != nil {
		wire.Discard()
		return nil, err
	}
	replies := make([]interface{}, len(cmds))
	for i, cmd := range cmds {
		// The general RESP readers map both null bulk strings and null arrays
		// to ErrNil. Only an actual null EXEC array authorizes resending.
		var aborted bool
		if cmd.Cmd == "EXEC" {
			prefix, err := wire.Reader.Peek(2)
			if err == nil && string(prefix) == "*-" {
				prefix, err = wire.Reader.Peek(5)
				aborted = err == nil && string(prefix) == "*-1\r\n"
			}
			if err != nil {
				wire.Discard()
				return nil, err
			}
		}
		reply, err := wire.Receive()
		if errors.Is(err, ErrNil) {
			if aborted {
				replies[i] = watchConflict{}
			}
			continue
		}
		if err != nil {
			wire.Discard()
			return nil, err
		}
		replies[i] = reply
	}
	return replies, nil
}

type watchConflict struct{}

func (w HashFieldWatch) check(wire TxnWire, asking bool) error {
	var cmds []Cmd
	if w.BusinessDB != 0 {
		cmds = append(cmds, Cmd{"SELECT", []interface{}{0}})
	}
	if asking {
		cmds = append(cmds, Cmd{Cmd: "ASKING"})
	}
	cmds = append(cmds, Cmd{"WATCH", []interface{}{w.Key}})
	if asking {
		cmds = append(cmds, Cmd{Cmd: "ASKING"})
	}
	cmds = append(cmds, Cmd{"HGET", []interface{}{w.Key, w.Field}})
	if w.BusinessDB != 0 {
		cmds = append(cmds, Cmd{"SELECT", []interface{}{w.BusinessDB}})
	}
	// Establish MULTI before sending business commands. A denied MULTI must
	// never turn the following commands into unguarded, standalone writes.
	if asking {
		cmds = append(cmds, Cmd{Cmd: "ASKING"})
	}
	cmds = append(cmds, Cmd{Cmd: "MULTI"})
	replies, err := wire.exchange(cmds)
	if err != nil {
		return err
	}
	for i, cmd := range cmds {
		if cmd.Cmd == "HGET" {
			var value string
			value, err = String(replies[i], nil)
			if errors.Is(err, ErrNil) || err == nil && value != w.Value {
				err = errors.New("replay reservation changed")
			}
		} else {
			err = StringIsOk(replies[i], nil)
		}
		if err != nil {
			// Discard if UNWATCH is denied or loses its reply. No subsequent
			// pool user may inherit a watch from this attempt.
			cleanup := "UNWATCH"
			if StringIsOk(replies[len(replies)-1], nil) == nil {
				cleanup = "DISCARD"
			}
			replies, cleanupErr := wire.exchange([]Cmd{{Cmd: cleanup}})
			if cleanupErr == nil {
				cleanupErr = StringIsOk(replies[0], nil)
			}
			if cleanupErr != nil {
				wire.Discard()
			}
			return errors.Join(err, cleanupErr)
		}
	}
	return nil
}

// Exec keeps business commands native, including commands forbidden in Lua.
// A changed hash can be caused by another sequence in the same slot. Retry
// only a complete null EXEC, rechecking this field on each attempt.
func (w HashFieldWatch) Exec(wire TxnWire, cmds []string, args [][]interface{}, asking bool) ([]interface{}, error) {
	batch := make([]Cmd, 0, len(cmds)+1)
	for i, cmd := range cmds {
		batch = append(batch, Cmd{cmd, args[i]})
	}
	batch = append(batch, Cmd{Cmd: "EXEC"})
	for attempt := 0; attempt < 16; attempt++ {
		if err := w.check(wire, asking); err != nil {
			return nil, errors.Join(ErrTxnNotExecuted, err)
		}
		replies, err := wire.exchange(batch)
		if err != nil {
			return nil, err
		}
		replies = append([]interface{}{ReplyOk}, replies...) // MULTI was verified by check.
		last := replies[len(replies)-1]
		if _, aborted := last.(watchConflict); aborted {
			queued := true
			for _, reply := range replies[1 : len(replies)-1] {
				queued = queued && reply == "QUEUED"
			}
			if queued {
				continue
			}
		}
		if err := CheckTxnRepliesError(replies, len(cmds)); err != nil {
			frame := &TxnReplyError{Replies: replies, Cause: err}
			// Retry a Cluster redirect only if EXEC itself proves that no
			// command ran. An error inside the EXEC array may follow writes.
			if _, complete := last.([]interface{}); !complete {
				// A rejected EXEC (for example NOPERM) can leave the socket
				// inside MULTI. Never hand it to another operation in that state.
				if redisErr, ok := last.(RedisError); !ok || !strings.HasPrefix(redisErr.Error(), "EXECABORT ") {
					wire.Discard()
				}
			}
			if redisErr, ok := last.(RedisError); ok {
				switch CheckReply(redisErr) {
				case KrespMove, KrespAsk:
					return nil, errors.Join(ErrTxnNotExecuted, redisErr, frame)
				}
				if strings.HasPrefix(redisErr.Error(), "EXECABORT ") {
					for _, reply := range replies[1 : len(replies)-1] {
						if status := CheckReply(reply); status == KrespMove || status == KrespAsk {
							return nil, errors.Join(ErrTxnNotExecuted, reply.(RedisError), frame)
						}
					}
				}
			}
			return nil, frame
		}
		return replies, nil
	}
	return nil, fmt.Errorf("%w: watched hash changed during 16 consecutive EXEC attempts", ErrTxnNotExecuted)
}
