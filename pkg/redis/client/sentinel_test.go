package client

import (
	"fmt"
	"io"
	"net"
	"reflect"
	"testing"
	"time"

	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/proto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSentinelRejectsDataNodeWithWrongRole(t *testing.T) {
	const (
		sentinelAddress = "sentinel-fixture"
		info            = "role:slave\r\n"
		timeout         = 5 * time.Second
	)
	serveReplica := func(ln *net.TCPListener) error {
		conn, err := ln.Accept()
		if err != nil {
			return err
		}
		defer conn.Close()
		if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
			return err
		}

		reader := proto.NewReader(conn, 4096)
		for _, step := range []struct {
			request []string
			reply   string
		}{
			{request: []string{"ping"}, reply: "+PONG\r\n"},
			{request: []string{"INFO", "replication"}, reply: fmt.Sprintf("$%d\r\n%s\r\n", len(info), info)},
		} {
			request, err := common.Strings(reader.ReadReply())
			if err != nil {
				return fmt.Errorf("read %q: %w", step.request, err)
			}
			if !reflect.DeepEqual(request, step.request) {
				return fmt.Errorf("received %q, want %q", request, step.request)
			}
			if _, err := io.WriteString(conn, step.reply); err != nil {
				return fmt.Errorf("reply to %q: %w", step.request, err)
			}
		}
		return nil
	}

	for _, tc := range []struct {
		name     string
		expected config.RedisRole
	}{
		{name: "reject_replica_as_master", expected: config.RedisRoleMaster},
		{name: "accept_replica", expected: config.RedisRoleSlave},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ln, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
			require.NoError(t, err)
			t.Cleanup(func() { _ = ln.Close() })
			require.NoError(t, ln.SetDeadline(time.Now().Add(timeout)))
			address := ln.Addr().String()
			done := make(chan error, 1)
			go func() { done <- serveReplica(ln) }()

			node, err := validateSentinelDataNode(config.RedisConfig{}, sentinelAddress, address, tc.expected)
			assert.NoError(t, <-done, "scripted replica")
			t.Logf("sentinel=%s data=%s expected=%s returned role=%s address=%q health=%q error=%v",
				sentinelAddress, address, tc.expected, node.Role, node.Address, node.Health, err)
			if tc.expected == config.RedisRoleMaster {
				assert.ErrorContains(t, err, sentinelAddress)
				assert.ErrorContains(t, err, address)
				assert.ErrorContains(t, err, "with role slave, expected master")
				assert.Equal(t, config.RedisNode{}, node)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, config.RedisRoleSlave, node.Role)
			assert.Equal(t, address, node.Address)
			assert.Equal(t, "online", node.Health)
		})
	}
}

func TestParseSentinelMaster(t *testing.T) {
	for _, tc := range []struct {
		name  string
		reply interface{}
		want  string
	}{
		{name: "ipv4", reply: []interface{}{[]byte("127.0.0.1"), []byte("6379")}, want: "127.0.0.1:6379"},
		{name: "ipv6", reply: []interface{}{[]byte("2001:db8::1"), []byte("6380")}, want: "[2001:db8::1]:6380"},
		{name: "hostname", reply: []interface{}{[]byte("redis.internal"), []byte("6381")}, want: "redis.internal:6381"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseSentinelMaster(tc.reply)
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestParseSentinelReplicasFiltersUnavailable(t *testing.T) {
	replica := func(ip, port, flags string) []interface{} {
		return []interface{}{
			[]byte("ip"), []byte(ip),
			[]byte("port"), []byte(port),
			[]byte("flags"), []byte(flags),
		}
	}
	reply := []interface{}{
		replica("127.0.0.1", "6380", "slave"),
		replica("127.0.0.1", "6381", "slave,s_down,disconnected"),
		replica("2001:db8::2", "6382", "slave"),
	}

	got, err := parseSentinelReplicas(reply)
	require.NoError(t, err)
	assert.Equal(t, []string{"127.0.0.1:6380", "[2001:db8::2]:6382"}, got)
}

func TestParseSentinelRepliesRejectMalformedData(t *testing.T) {
	_, err := parseSentinelMaster([]interface{}{[]byte("127.0.0.1")})
	require.Error(t, err)

	_, err = parseSentinelReplicas([]interface{}{[]interface{}{[]byte("ip")}})
	require.Error(t, err)

	_, err = joinSentinelAddress("127.0.0.1", "not-a-port")
	require.Error(t, err)
}

func TestRoleFromReplicationInfo(t *testing.T) {
	role, err := roleFromReplicationInfo("# Replication\r\nrole:master\r\n")
	require.NoError(t, err)
	assert.Equal(t, "master", role.String())

	_, err = roleFromReplicationInfo("connected_slaves:1\r\n")
	require.Error(t, err)
}
