//go:build integration && coverage_topology

package cmd

import (
	"bytes"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/checkpoint"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/proto"
	usync "github.com/mgtv-tech/redis-GunYu/pkg/sync"
	"github.com/mgtv-tech/redis-GunYu/syncer"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type slotsProbe struct {
	forwarded bool
	err       error
}

func answerSlotsProbe(conn net.Conn, seed string, forward bool) error {
	defer conn.Close()
	deadline := time.Now().Add(3 * time.Second)
	if err := conn.SetDeadline(deadline); err != nil {
		return err
	}
	command, err := common.Strings(proto.NewReader(conn, 4096).ReadReply())
	if err != nil {
		return err
	}
	if len(command) != 2 || !strings.EqualFold(command[0], "CLUSTER") || !strings.EqualFold(command[1], "SLOTS") {
		return fmt.Errorf("unexpected startup request %q", command)
	}
	if !forward {
		_, err = io.WriteString(conn, "-ERR coverage test topology unavailable\r\n")
		return err
	}
	up, err := net.DialTimeout("tcp", seed, time.Second)
	if err != nil {
		return err
	}
	defer up.Close()
	if err := up.SetDeadline(deadline); err != nil {
		return err
	}
	if _, err := io.WriteString(up, "*2\r\n$7\r\nCLUSTER\r\n$5\r\nSLOTS\r\n"); err != nil {
		return err
	}
	var frame bytes.Buffer
	slots, err := common.Values(proto.NewReader(io.TeeReader(up, &frame), 4096).ReadReply())
	if err != nil {
		return err
	}
	if len(slots) == 0 {
		return fmt.Errorf("empty CLUSTER SLOTS from %s", seed)
	}
	_, err = frame.WriteTo(conn)
	return err
}

func topologyProbe(t *testing.T, seed string) (string, *atomic.Bool, <-chan slotsProbe) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	var forward atomic.Bool
	events := make(chan slotsProbe, 1)
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		defer close(events)
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			mode := forward.Load()
			event := slotsProbe{mode, answerSlotsProbe(conn, seed, mode)}
			select {
			case events <- event:
			case <-stop:
				return
			}
		}
	}()
	t.Cleanup(func() { close(stop); listener.Close(); <-done })
	return listener.Addr().String(), &forward, events
}

func TestTypologyProbeRecoversBeforeRestart(t *testing.T) {
	t.Run("probe_error_then_master_change", func(t *testing.T) {
		seed := integrationLoopback(t, "NEXT_COVERAGE_CLUSTER_ADDR")
		version := os.Getenv("TEST_REDIS_CLUSTER_VERSION")
		require.NotEmpty(t, version)
		real := config.RedisConfig{Addresses: config.SliceString{seed}, Type: config.RedisTypeCluster, Version: version}
		require.NoError(t, redis.FixTopology(&real))
		var shard *config.RedisClusterShard
		for _, s := range real.GetClusterShards() {
			if len(s.Slaves) > 0 && len(s.Slots.Ranges) > 0 {
				shard = s
				break
			}
		}
		require.NotNil(t, shard)
		master, replica := shard.Master.Address, shard.Slaves[0].Address
		primary, secondary := openTopologyNode(t, master), openTopologyNode(t, replica)
		var key string
		var slot int
		var err error
		prefix := fmt.Sprintf("coverage:topology:%d:", time.Now().UnixNano())
		r := shard.Slots.Ranges[0]
		for i := 0; i < 16384; i++ {
			candidate := fmt.Sprintf("%s%d", prefix, i)
			slot, err = common.Int(primary.Do("CLUSTER", "KEYSLOT", candidate))
			require.NoError(t, err)
			if slot >= r.Left && slot <= r.Right {
				key = candidate
				break
			}
		}
		require.NotEmpty(t, key)
		_, err = primary.Do("SET", key, "before-failure")
		require.NoError(t, err)
		counter := "{" + key + "}:counter"
		n, err := common.Int(primary.Do("INCRBY", counter, 3))
		require.NoError(t, err)
		require.Equal(t, 3, n)
		acks, err := common.Int(primary.Do("WAIT", 1, 10000))
		require.NoError(t, err)
		require.Equal(t, 1, acks)
		t.Logf("key=%s slot=%d range=%v master=%s replica=%s acknowledged=%d", key, slot, r, master, replica, acks)
		owner := func(wantReplica string) (string, error) {
			cfg := real.Clone()
			if err := redis.FixTopology(cfg); err != nil {
				return "", err
			}
			for _, s := range cfg.GetClusterShards() {
				if shard.Slots.Equal(&s.Slots) {
					cfg.Addresses = config.SliceString{s.Master.Address}
					selected := cfg.SelNodes(false, config.SelNodeStrategyPreferSlave)
					if s.Master.Role != config.RedisRoleMaster || len(selected) != 1 ||
						selected[0].Address() != wantReplica || selected[0].SelectedRole() != config.RedisRoleSlave {
						return "", fmt.Errorf("shard at %s has no selectable replica at %s", s.Master.Address, wantReplica)
					}
					return s.Master.Address, nil
				}
			}
			return "", fmt.Errorf("slot ranges %v missing", shard.Slots.Ranges)
		}

		cfg := config.GetSyncerConfig()
		saved := *cfg
		t.Cleanup(func() { *cfg = saved })
		addr, forward, events := topologyProbe(t, seed)
		monitored := real.Clone()
		monitored.Addresses = config.SliceString{addr}
		txn := false
		cfg.Input = &config.InputConfig{Redis: monitored, Mode: config.InputModeDynamic, SyncFrom: config.SelNodeStrategyMaster}
		cfg.Output = &config.OutputConfig{Redis: &real, Replay: config.ReplayConfig{ReplayTransaction: &txn}}
		cfg.Server.CheckRedisTypologyTicker = 100 * time.Millisecond
		wait := usync.NewWaitCloser(nil)
		t.Cleanup(func() { wait.Close(nil) })
		NewSyncerCmd().checkTypology(wait, true, false, false)
		count := 0
		next := func(want bool) {
			t.Helper()
			deadline := time.After(10 * time.Second)
			for {
				select {
				case event, ok := <-events:
					require.True(t, ok, "probe listener closed")
					count++
					t.Logf("probe %d forwarded=%t err=%v", count, event.forwarded, event.err)
					require.NoError(t, event.err)
					if event.forwarded == want {
						return
					}
				case <-wait.Done():
					t.Fatalf("restart at probe %d: %v", count, wait.Error())
				case <-deadline:
					t.Fatalf("timeout after probe %d", count)
				}
			}
		}
		next(false)
		next(false)
		require.False(t, wait.IsClosed())
		forward.Store(true)
		next(true)
		next(true)
		// WAIT confirms the write on the replica. CLUSTER SHARDS can take
		// longer to advertise that replica as online on a newly created cluster.
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			current, err := owner(replica)
			if assert.NoError(c, err) {
				assert.Equal(c, master, current)
			}
		}, 10*time.Second, 100*time.Millisecond)
		require.False(t, wait.IsClosed())
		reply, err := common.String(secondary.Do("CLUSTER", "FAILOVER", "FORCE"))
		require.NoError(t, err)
		require.Equal(t, "OK", reply)
		deadline := time.After(15 * time.Second)
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		restart := wait.Done()
		var got string
		for got != replica || restart != nil {
			select {
			case event, ok := <-events:
				require.True(t, ok, "probe listener closed")
				count++
				require.NoError(t, event.err, "probe %d", count)
				require.True(t, event.forwarded)
			case <-restart:
				require.ErrorIs(t, wait.Error(), syncer.ErrRestart)
				require.Equal(t, syncer.ErrRestart, wait.Error())
				restart = nil
			case <-ticker.C:
				role, err := common.Values(secondary.Do("ROLE"))
				require.NoError(t, err)
				require.NotEmpty(t, role)
				name, err := common.String(role[0], nil)
				require.NoError(t, err)
				if name == "master" {
					got, err = owner(master)
					if err != nil {
						t.Logf("transitional topology: %v", err)
					}
				}
			case <-deadline:
				t.Fatalf("expected owner=%s, last owner=%s probes=%d restart=%v", replica, got, count, wait.Error())
			}
		}
		cli, err := client.NewRedis(real)
		require.NoError(t, err)
		defer cli.Close()
		value, err := common.String(cli.Do("GET", key))
		require.NoError(t, err)
		require.Equal(t, "before-failure", value)
		n, err = common.Int(cli.Do("INCRBY", counter, 4))
		require.NoError(t, err)
		require.Equal(t, 7, n)
		stored, err := common.String(secondary.Do("GET", counter))
		require.NoError(t, err)
		require.Equal(t, "7", stored)
		t.Logf("owner=%s restart=%v GET=%q", got, wait.Error(), value)
	})
}

func openTopologyNode(t *testing.T, addr string) client.Redis {
	t.Helper()
	host, port, err := net.SplitHostPort(addr)
	require.NoError(t, err)
	require.True(t, net.ParseIP(host).IsLoopback(), addr)
	root := os.Getenv("NEXT_COVERAGE_REDIS_DIR")
	require.NotEmpty(t, root)
	pid, err := os.ReadFile(filepath.Join(root, "topology-"+port, "redis.pid"))
	require.NoError(t, err)
	node, err := client.NewRedis(config.RedisConfig{Type: config.RedisTypeStandalone, Addresses: config.SliceString{addr}})
	require.NoError(t, err)
	t.Cleanup(func() { node.Close() })
	info, err := common.String(node.Do("INFO", "server"))
	require.NoError(t, err)
	require.Contains(t, info, "\r\nprocess_id:"+strings.TrimSpace(string(pid))+"\r\n")
	return node
}

func TestWritesDuringRealSlotTransfer(t *testing.T) {
	seed := integrationLoopback(t, "NEXT_COVERAGE_CLUSTER_ADDR")
	cfg := config.RedisConfig{Type: config.RedisTypeCluster, Addresses: []string{seed}, Version: os.Getenv("TEST_REDIS_CLUSTER_VERSION"), ClusterOptions: &config.RedisClusterOptions{HandleAskErr: true, HandleMoveErr: true}}
	require.NoError(t, redis.FixTopology(&cfg))
	shards := cfg.GetClusterShards()
	require.GreaterOrEqual(t, len(shards), 2)
	masters := make([]client.Redis, 0, len(shards))
	for _, s := range shards {
		masters = append(masters, openTopologyNode(t, s.Master.Address))
	}
	// Cache the old owner before the slot enters migration.
	routed, err := client.NewRedis(cfg)
	require.NoError(t, err)
	defer routed.Close()
	source, dest := masters[0], masters[1]
	const destIdx = 1
	slot := -1
	for _, r := range shards[0].Slots.Ranges {
		for candidate := r.Left; candidate <= r.Right; candidate++ {
			n, err := common.Int(source.Do("CLUSTER", "COUNTKEYSINSLOT", candidate))
			require.NoError(t, err)
			if n == 0 {
				slot = candidate
				break
			}
		}
		if slot >= 0 {
			break
		}
	}
	require.NotEqual(t, -1, slot, "no vacant slot on the source primary")
	key := "slot-transfer:{" + checkpoint.BisyncSlotTag(uint16(slot)) + "}"
	actualSlot, err := common.Int(source.Do("CLUSTER", "KEYSLOT", key))
	require.NoError(t, err)
	require.Equal(t, slot, actualSlot)
	sourceID, err := common.String(source.Do("CLUSTER", "MYID"))
	require.NoError(t, err)
	destID, err := common.String(dest.Do("CLUSTER", "MYID"))
	require.NoError(t, err)
	setSlot := func(node client.Redis, state, id string) {
		t.Helper()
		require.NoError(t, common.StringIsOk(node.Do("CLUSTER", "SETSLOT", slot, state, id)))
	}
	count := func(node client.Redis) int {
		t.Helper()
		n, err := common.Int(node.Do("CLUSTER", "COUNTKEYSINSLOT", slot))
		require.NoError(t, err)
		return n
	}
	require.Zero(t, count(source))
	require.Zero(t, count(dest))
	setSlot(dest, "IMPORTING", sourceID)
	setSlot(source, "MIGRATING", destID)
	_, err = source.Do("GET", key)
	require.ErrorContains(t, err, fmt.Sprintf("ASK %d %s", slot, shards[destIdx].Master.Address))
	n, err := common.Int(routed.Do("INCRBY", key, 3))
	require.NoError(t, err)
	require.Equal(t, 3, n)
	require.Zero(t, count(source))
	require.Equal(t, 1, count(dest))
	setSlot(dest, "NODE", destID)
	for i, node := range masters {
		if i != destIdx {
			setSlot(node, "NODE", destID)
		}
	}
	_, err = source.Do("GET", key)
	require.ErrorContains(t, err, fmt.Sprintf("MOVED %d %s", slot, shards[destIdx].Master.Address))
	n, err = common.Int(routed.Do("INCRBY", key, 4))
	require.NoError(t, err)
	require.Equal(t, 7, n)
	v, err := common.String(dest.Do("GET", key))
	require.NoError(t, err)
	require.Equal(t, "7", v)
	require.Zero(t, count(source))
	require.Equal(t, 1, count(dest))
	t.Logf("slot=%d source=%s importer=%s accepted counts=3,7", slot, shards[0].Master.Address, shards[destIdx].Master.Address)
}
