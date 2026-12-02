package conn

import (
	"net/http/httptest"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/stretchr/testify/require"
)

func TestACLHandshakeAndTLSReplay(t *testing.T) {
	// Use Go's local test certificate with an isolated RESP server.
	cert := httptest.NewTLSServer(nil)
	defer cert.Close()
	s, err := miniredis.RunTLS(cert.TLS.Clone())
	require.NoError(t, err)
	defer s.Close()
	s.RequireUserAuth("writer", "test-secret")
	cfg := config.RedisConfig{Type: config.RedisTypeStandalone, Addresses: []string{s.Addr()}, TlsEnable: true, UserName: "writer", Password: "wrong"}
	_, err = NewRedisConn(cfg)
	require.ErrorContains(t, err, "WRONGPASS")
	cfg.Password = "test-secret"
	c, err := NewRedisConn(cfg)
	require.NoError(t, err)
	defer c.Close()
	require.NotNil(t, c.BufioReader())
	require.NotNil(t, c.BufioWriter())
	v, err := c.Do("INCRBY", "balance", 3)
	require.NoError(t, err)
	require.EqualValues(t, 3, v)
	require.NoError(t, c.Close())
	b := c.NewTxnBatcher()
	require.NoError(t, b.Put("INCRBY", "balance", 4))
	_, err = b.Exec()
	require.Error(t, err)
	v, err = s.Get("balance")
	require.NoError(t, err)
	require.Equal(t, "3", v)
}

func TestHandshakeRefusesUnexpectedSuccessFrame(t *testing.T) {
	for _, cmd := range []string{"AUTH", "PING"} {
		s := miniredis.RunT(t)
		s.Server().SetPreHook(func(p *server.Peer, c string, _ ...string) bool {
			if c == cmd {
				p.WriteInline("DENIED")
				return true
			}
			return false
		})
		cfg := config.RedisConfig{Addresses: []string{s.Addr()}}
		if cmd == "AUTH" {
			cfg.Password = "fixture"
		}
		c, err := NewRedisConn(cfg)
		require.Nil(t, c)
		require.ErrorContains(t, err, "DENIED")
	}
}
