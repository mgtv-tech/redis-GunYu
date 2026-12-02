package syncer

import (
	"fmt"
	"io"
	"net"
	"reflect"
	"testing"
	"time"

	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/proto"
	usync "github.com/mgtv-tech/redis-GunYu/pkg/sync"
	"github.com/stretchr/testify/require"
)

type ackOffsetWriter struct {
	AofChannelWriter
}

func (ackOffsetWriter) Right() int64 { return 123 }

func TestRedisInputACKUsesAcceptedOffsetAfterFullSync(t *testing.T) {
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	deadline := time.Now().Add(8 * time.Second)
	require.NoError(t, listener.SetDeadline(deadline))

	received := make(chan []string, 2)
	done := make(chan error, 1)
	go func() {
		done <- func() error {
			conn, err := listener.Accept()
			if err != nil {
				return err
			}
			defer conn.Close()
			if err := conn.SetDeadline(deadline); err != nil {
				return err
			}
			reader := proto.NewReader(conn, 4096)
			ping, err := common.Strings(reader.ReadReply())
			if err != nil || !reflect.DeepEqual(ping, []string{"ping"}) {
				return fmt.Errorf("handshake = %q, error %v; want PING", ping, err)
			}
			if _, err := io.WriteString(conn, "+PONG\r\n"); err != nil {
				return err
			}
			for i := 0; i < cap(received); i++ {
				args, err := common.Strings(reader.ReadReply())
				if err != nil {
					return fmt.Errorf("read ACK %d: %w", i+1, err)
				}
				received <- args
			}
			return nil
		}()
		close(received)
	}()

	cfg := config.RedisConfig{Type: config.RedisTypeStandalone, Addresses: []string{listener.Addr().String()}}
	source, err := redis.NewStandaloneRedis(cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = source.Close() })
	input := NewRedisInput(cfg)
	t.Cleanup(func() { _ = input.Stop() })
	wait := usync.NewWaitCloser(nil)
	t.Cleanup(func() { wait.Close(nil) })
	input.fsm.SetState(SyncStateFullSyncing)
	input.startSyncAck(wait, ackOffsetWriter{}, source)

	assertACK := func(offset string) {
		t.Helper()
		select {
		case args, ok := <-received:
			if !ok {
				t.Fatalf("source ended before ACK %s: %v", offset, <-done)
			}
			require.Equal(t, []string{"replconf", "ack", offset}, args)
		case <-wait.Done():
			t.Fatalf("ACK loop ended before offset %s: %v", offset, wait.Error())
		case <-time.After(4 * time.Second):
			t.Fatalf("timed out waiting for ACK %s", offset)
		}
	}
	assertACK("0")
	input.fsm.SetState(SyncStateFullSynced)
	// Entering incremental sync closes the FullSynced state notification.
	input.fsm.SetState(SyncStateIncrSyncing)
	assertACK("123")
	wait.Close(nil)
	require.NoError(t, <-done)
}
