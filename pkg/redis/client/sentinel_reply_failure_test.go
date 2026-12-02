package client

import (
	"bufio"
	"errors"
	"net"
	"strings"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/stretchr/testify/require"
)

func TestSentinelDiscoveryRejectsInvalidRouteBeforeWrite(t *testing.T) {
	data, sent := miniredis.RunT(t), miniredis.RunT(t)
	require.NoError(t, data.Set("balance", "77"))
	h, port, err := net.SplitHostPort(data.Addr())
	require.NoError(t, err)
	for _, failure := range []string{"master_error", "master_shape", "replicas_error", "replicas_shape", "data_info", "bad_role"} {
		failure := failure
		t.Run(failure, func(t *testing.T) {
			data.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
				if !strings.EqualFold(cmd, "info") {
					return false
				}
				if failure == "data_info" {
					p.WriteError("ERR unavailable")
				} else {
					p.WriteBulk("role:unknown\r\n")
				}
				return true
			})
			sent.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
				if !strings.EqualFold(cmd, "sentinel") {
					return false
				}
				if args[0] == "get-master-addr-by-name" {
					switch failure {
					case "master_error":
						p.WriteError("ERR unavailable")
					case "master_shape":
						p.WriteLen(2)
						p.WriteLen(0)
						p.WriteBulk(port)
					default:
						p.WriteLen(2)
						p.WriteBulk(h)
						p.WriteBulk(port)
					}
				} else {
					switch failure {
					case "replicas_error":
						p.WriteError("ERR unavailable")
					case "replicas_shape":
						p.WriteLen(1)
						p.WriteInt(9)
					default:
						p.WriteLen(0)
					}
				}
				return true
			})
			cfg := config.RedisConfig{Type: config.RedisTypeSentinel, Addresses: []string{sent.Addr()}, SentinelOptions: &config.RedisSentinelOptions{MasterName: "orders"}}
			cli, err := NewRedis(cfg)
			require.Error(t, err)
			require.Nil(t, cli)
			v, err := data.Get("balance")
			require.NoError(t, err)
			require.Equal(t, "77", v)
		})
	}
	for _, cfg := range []config.RedisConfig{{}, {SentinelOptions: &config.RedisSentinelOptions{MasterName: "orders"}}} {
		_, err := ResolveSentinel(cfg)
		require.Error(t, err)
	}
}

type interruptedFrameWriter struct{}

func (interruptedFrameWriter) Write([]byte) (int, error) { return 0, errors.New("output closed") }
func TestEncodingFailurePropagatesForEveryFrameType(t *testing.T) {
	for _, frame := range []Resp{&String{}, &Error{}, &Int{}, &BulkBytes{}, &Array{}} {
		w := bufio.NewWriterSize(interruptedFrameWriter{}, 1)
		require.NoError(t, w.WriteByte('x'))
		require.ErrorContains(t, Encode(w, frame, true), "output closed")
		require.Panics(t, func() { MustEncode(w, frame) })
	}
	_, err := EncodeToBytes(nil)
	require.Error(t, err)
	require.Panics(t, func() { MustEncodeToBytes(nil) })
}
