package conn

import (
	"bufio"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/log"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/proto"
	"github.com/mgtv-tech/redis-GunYu/pkg/util"
)

const (
	ReaderBufferSize = 512 * 1024
	WriterBufferSize = 1 * 1024 * 1024
)

type RedisConn struct {
	guard          sync.RWMutex
	pendingReplies atomic.Int64
	protoReader    *proto.Reader
	protoWriter    *proto.Writer
	conn           net.Conn
	// @TODO
	// readTimeout  time.Duration
	// writeTimeout time.Duration
	cfg    config.RedisConfig
	closed atomic.Bool
}

func NewRedisConn(cfg config.RedisConfig) (*RedisConn, error) {
	r := &RedisConn{
		cfg: cfg,
	}
	var dialer net.Dialer
	var err error
	dialer.Timeout = 5 * time.Second
	if cfg.TlsEnable {
		r.conn, err = tls.DialWithDialer(&dialer, "tcp", cfg.Address(), &tls.Config{InsecureSkipVerify: true})
	} else {
		r.conn, err = dialer.Dial("tcp", cfg.Address())
	}
	if err != nil {
		return nil, fmt.Errorf("dial failed. address(%s), tls(%v), err(%v)", cfg.Address(), cfg.TlsEnable, err)
	}

	r.protoReader = proto.NewReader(r.conn, ReaderBufferSize)
	r.protoWriter = proto.NewWriter(r.conn, WriterBufferSize)

	// auth
	if cfg.Password != "" {
		var reply string
		var err error
		if cfg.UserName != "" {
			reply, err = r.doGetString("auth", cfg.UserName, cfg.Password)
		} else {
			reply, err = r.doGetString("auth", cfg.Password)
		}
		if err != nil {
			return nil, err
		}
		if reply != "OK" {
			return nil, fmt.Errorf("auth failed with reply: %s", reply)
		}
	}

	// ping to test connection
	reply, err := r.doGetString("ping")
	if err != nil {
		return nil, err
	}
	if reply != "PONG" {
		return nil, fmt.Errorf("ping failed with reply: " + reply)
	}

	return r, nil
}

func (r *RedisConn) Close() error {
	if r.closed.CompareAndSwap(false, true) {
		err := r.conn.Close()
		if err != nil {
			log.Errorf("close redis error : %v", err)
		}
		return err
	}
	return nil
}

func (r *RedisConn) RedisType() config.RedisType {
	return config.RedisTypeStandalone
}

func (r *RedisConn) Addresses() []string {
	return r.cfg.Addresses
}

func (r *RedisConn) doGetString(cmd string, args ...interface{}) (string, error) {
	err := r.sendAndFlush(cmd, args...)
	if err != nil {
		return "", err
	}
	replyInterface, err := r.receive()
	if err != nil {
		return "", err
	}
	reply := replyInterface.(string)
	return reply, nil
}

func (r *RedisConn) Do(cmd string, args ...interface{}) (interface{}, error) {
	r.guard.Lock()
	defer r.guard.Unlock()

	err := r.sendAndFlush(cmd, args...)
	if err != nil {
		return nil, err
	}
	return r.receive()
}

func (r *RedisConn) IterateNodes(result func(string, interface{}, error), cmd string, args ...interface{}) {
	reply, err := r.Do(cmd, args...)
	result(r.cfg.Address(), reply, err)
}

// @TODO 需要调用Flush吗？cluster模式并没有调用
func (r *RedisConn) Send(cmd string, args ...interface{}) error {
	r.guard.Lock()
	defer r.guard.Unlock()

	return r.send(cmd, args...)
}

func (r *RedisConn) send(cmd string, args ...interface{}) error {
	argsInterface := make([]interface{}, len(args)+1)
	argsInterface[0] = cmd
	copy(argsInterface[1:], args)
	err := r.protoWriter.WriteArgs(argsInterface)
	if err == nil {
		r.pendingReplies.Add(1)
	}
	return err
}

func (r *RedisConn) SendAndFlush(cmd string, args ...interface{}) error {
	r.guard.Lock()
	defer r.guard.Unlock()

	return r.sendAndFlush(cmd, args...)
}

func (r *RedisConn) sendAndFlush(cmd string, args ...interface{}) error {
	err := r.send(cmd, args...)
	if err != nil {
		return err
	}
	return r.flush()
}

func (r *RedisConn) flush() error {
	return r.protoWriter.Flush()
}

func (r *RedisConn) Receive() (interface{}, error) {
	r.guard.Lock()
	defer r.guard.Unlock()

	return r.receive()
}

func (r *RedisConn) receive() (interface{}, error) {
	reply, err := r.protoReader.ReadReply()
	if r.pendingReplies.Load() > 0 {
		r.pendingReplies.Add(-1)
	}
	return reply, err
}

func (r *RedisConn) ReceiveString() (string, error) {
	return common.String(r.Receive())
}

func (r *RedisConn) ReceiveBool() (bool, error) {
	return common.Bool(r.Receive())
}

// Reader is not thread safe
func (r *RedisConn) BufioReader() *bufio.Reader {
	return r.protoReader.BufioReader()
}

// Writer is not thread safe
func (r *RedisConn) BufioWriter() *bufio.Writer {
	return r.protoWriter.BufioWriter()
}

func (r *RedisConn) Flush() error {
	r.guard.Lock()
	defer r.guard.Unlock()
	return r.flush()
}

func (r *RedisConn) NewBatcher(bool) common.CmdBatcher {
	return &batcher{
		conn: r,
	}
}

func (r *RedisConn) NewTxnBatcher() common.CmdBatcher {
	return &txnBatcher{
		conn: r,
	}
}

type batcher struct {
	conn    *RedisConn
	cmds    []string
	cmdArgs [][]interface{}
}

type txnBatcher struct {
	watch          *common.HashFieldWatch
	watchOnce      sync.Once
	watchedReplies []interface{}
	watchedErr     error
	conn           *RedisConn
	cmds           []string
	cmdArgs        [][]interface{}
}

func (tb *batcher) Put(cmd string, args ...interface{}) error {
	tb.cmds = append(tb.cmds, cmd)
	tb.cmdArgs = append(tb.cmdArgs, args)
	return nil
}

func (tb *txnBatcher) Put(cmd string, args ...interface{}) error {
	tb.cmds = append(tb.cmds, cmd)
	tb.cmdArgs = append(tb.cmdArgs, args)
	return nil
}

func (tb *batcher) Len() int {
	return len(tb.cmds)
}

func (tb *txnBatcher) Len() int {
	return len(tb.cmds)
}

func (tb *batcher) Exec() ([]interface{}, error) {
	tb.conn.guard.Lock()
	defer tb.conn.guard.Unlock()

	replies := []interface{}{}
	exec := util.OpenCircuitExec{}

	for i := 0; i < len(tb.cmds); i++ {
		exec.Do(func() error { return tb.conn.send(tb.cmds[i], tb.cmdArgs[i]...) })
	}

	err := exec.Do(func() error { return tb.conn.flush() })
	if err != nil {
		tb.conn.Close()
		return nil, err
	}

	receiveSize := len(tb.cmds)

	for i := 0; i < receiveSize; i++ {
		rpl, err := tb.conn.receive()
		if err != nil {
			if err == common.ErrNil {
				replies = append(replies, nil)
				continue
			}
			tb.conn.Close()
			return nil, err
		}

		rpl, err = common.HandleReply(rpl)
		if err != nil {
			tb.conn.Close()
			return nil, err
		}

		replies = append(replies, rpl)
	}
	if err := common.CheckRepliesError(replies); err != nil {
		return nil, err
	}
	return replies, nil
}

func (tb *batcher) Dispatch() error {
	if len(tb.cmds) == 0 {
		return nil
	}

	tb.conn.guard.Lock()
	defer tb.conn.guard.Unlock()

	exec := util.OpenCircuitExec{}

	for i := 0; i < len(tb.cmds); i++ {
		exec.Do(func() error { return tb.conn.send(tb.cmds[i], tb.cmdArgs[i]...) })
	}

	err := exec.Do(func() error { return tb.conn.flush() })
	if err != nil {
		tb.conn.Close()
		return err
	}
	return nil
}

func (tb *txnBatcher) WatchHashField(w common.HashFieldWatch) error {
	tb.watch = &w
	return nil
}

func (tb *txnBatcher) Dispatch() error {
	if len(tb.cmds) == 0 {
		return nil
	}

	if tb.watch != nil {
		tb.watchOnce.Do(func() {
			tb.conn.guard.Lock()
			defer tb.conn.guard.Unlock()
			if tb.conn.pendingReplies.Load() != 0 {
				tb.watchedErr = errors.Join(common.ErrTxnNotExecuted, errors.New("cannot watch with unread Redis replies"))
				return
			}
			// Read the complete frame here so another pipelined batch cannot
			// consume this transaction's HGET or EXEC reply on the shared socket.
			wire := common.TxnWire{
				Reader: tb.conn.protoReader.BufioReader(),
				Send:   tb.conn.send, Flush: tb.conn.flush, Discard: func() { _ = tb.conn.Close() },
				Receive: func() (interface{}, error) {
					reply, err := tb.conn.receive()
					var redisErr proto.RedisError
					if errors.As(err, &redisErr) {
						return common.RedisError(redisErr), nil
					}
					return reply, err
				},
			}
			tb.watchedReplies, tb.watchedErr = tb.watch.Exec(wire, tb.cmds, tb.cmdArgs, false)
		})
		return tb.watchedErr
	}

	tb.conn.guard.Lock()
	defer tb.conn.guard.Unlock()

	exec := util.OpenCircuitExec{}
	exec.Do(func() error { return tb.conn.send("multi") })
	for i := 0; i < len(tb.cmds); i++ {
		exec.Do(func() error { return tb.conn.send(tb.cmds[i], tb.cmdArgs[i]...) })
	}
	exec.Do(func() error { return tb.conn.send("exec") })

	err := exec.Do(func() error { return tb.conn.flush() })
	if err != nil {
		tb.conn.Close()
		return err
	}
	return nil
}

func (tb *batcher) Receive() ([]interface{}, error) {
	replies := []interface{}{}

	receiveSize := len(tb.cmds)

	for i := 0; i < receiveSize; i++ {
		rpl, err := tb.conn.receive()
		if err != nil {
			if err == common.ErrNil {
				replies = append(replies, nil)
				continue
			}
			tb.conn.Close()
			return nil, err
		}

		rpl, err = common.HandleReply(rpl)
		if err != nil {
			tb.conn.Close()
			return nil, err
		}

		replies = append(replies, rpl)
	}
	if err := common.CheckRepliesError(replies); err != nil {
		return nil, err
	}
	return replies, nil
}

func (tb *txnBatcher) Receive() ([]interface{}, error) {
	if tb.watch != nil {
		if err := tb.Dispatch(); err != nil {
			return nil, err
		}
		return tb.watchedReplies, tb.watchedErr
	}
	replies := []interface{}{}
	if len(tb.cmds) == 0 {
		return replies, nil
	}

	receiveSize := len(tb.cmds) + 2
	for i := 0; i < receiveSize; i++ {
		rpl, err := tb.conn.receive()
		if err != nil {
			if err == common.ErrNil {
				replies = append(replies, nil)
				continue
			}
			var redisErr proto.RedisError
			if errors.As(err, &redisErr) {
				// Keep draining the fixed MULTI/<cmds>/EXEC reply framing on
				// server-level Redis errors (e.g., NOPERM/EXECABORT) so the
				// connection stays aligned instead of closing shared conns.
				rpl = common.RedisError(redisErr)
			} else {
				tb.conn.Close()
				return nil, err
			}
		}

		rpl, err = common.HandleReply(rpl)
		if err != nil {
			tb.conn.Close()
			return nil, err
		}

		replies = append(replies, rpl)
	}
	if err := common.CheckTxnRepliesError(replies, len(tb.cmds)); err != nil {
		return nil, &common.TxnReplyError{Replies: replies, Cause: err}
	}
	return replies, nil
}

func (tb *txnBatcher) Exec() ([]interface{}, error) {
	if err := tb.Dispatch(); err != nil {
		return nil, err
	}
	return tb.Receive()
}
