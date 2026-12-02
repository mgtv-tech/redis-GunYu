package redis

import (
	"fmt"
	"testing"

	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client/common"
	"github.com/stretchr/testify/require"
)

func TestMigratingSlotFromAskToMoved(t *testing.T) {
	const key = "counts:{move}"
	slot := hash(key)
	step := func(n string) []string { return []string{"INCRBY", key, n} }
	target := newMovedEndpoint(t, "target", movedStep{[]string{"ASKING"}, "+OK\r\n"}, movedStep{step("2"), ""}, movedStep{step("3"), ""}, movedStep{step("4"), ""})
	source := newMovedEndpoint(t, "source", movedStep{step("2"), fmt.Sprintf("-ASK %d %s\r\n", slot, target.address)}, movedStep{step("3"), fmt.Sprintf("-MOVED %d %s\r\n", slot, target.address)}, movedStep{[]string{"CLUSTER", "SLOTS"}, clusterSlotsReply(target.address)})
	c := newRedirectTestCluster()
	defer c.Close()
	c.handleAskError = true
	c.handleMoveError = true
	orig := newRedirectTestNode(source.address)
	c.nodes[source.address] = orig
	c.slots[slot] = orig
	// The importer is already a known cluster member during ASK.
	c.nodes[target.address] = newRedirectTestNode(target.address)
	v, err := common.Int(c.Do("INCRBY", key, "2"))
	require.NoError(t, err)
	require.Equal(t, 2, v)
	require.Same(t, orig, c.slots[slot])
	v, err = common.Int(c.Do("INCRBY", key, "3"))
	require.NoError(t, err)
	require.Equal(t, 5, v)
	// Install the notified topology, as the background refresh loop does.
	err = c.update(orig)
	require.NoError(t, err)
	require.Equal(t, target.address, c.slots[slot].address)
	v, err = common.Int(c.Do("INCRBY", key, "4"))
	require.NoError(t, err)
	require.Equal(t, 9, v)
	source.checkCounter(t, 0)
	target.checkCounter(t, 9, 2, 3, 4)
}

func TestFailedSlotRefreshKeepsCurrentWritableOwner(t *testing.T) {
	key := "counter:{refresh}"
	for _, tc := range []struct{ name, slots string }{
		{"missing_master", "*1\r\n*2\r\n:0\r\n:16383\r\n"},
		{"missing_port", "*1\r\n*3\r\n:0\r\n:16383\r\n*1\r\n+127.0.0.1\r\n"},
		{"invalid_left", "*1\r\n*3\r\n+bad\r\n:16383\r\n*2\r\n+127.0.0.1\r\n:7000\r\n"},
		{"invalid_right", "*1\r\n*3\r\n:0\r\n+bad\r\n*2\r\n+127.0.0.1\r\n:7000\r\n"},
		{"incomplete", "*1\r\n*3\r\n:0\r\n:999\r\n*2\r\n+127.0.0.1\r\n:7000\r\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newMovedEndpoint(t, "original", movedStep{[]string{"CLUSTER", "SLOTS"}, tc.slots}, movedStep{[]string{"INCRBY", key, "3"}, ""})
			c := newRedirectTestCluster()
			defer c.Close()
			node := newRedirectTestNode(s.address)
			c.nodes[s.address] = node
			c.slots[hash(key)] = node
			require.Error(t, c.update(node))
			require.Same(t, node, c.slots[hash(key)])
			count, err := common.Int(c.Do("INCRBY", key, "3"))
			require.NoError(t, err)
			require.Equal(t, 3, count)
			s.checkCounter(t, 3, 3)
		})
	}
}

func TestImporterRejectsWriteThenAcceptsRetry(t *testing.T) {
	key := "account:{moving}"
	slot := hash(key)
	incr := []string{"INCRBY", key, "3"}
	asking := movedStep{[]string{"ASKING"}, "+OK\r\n"}
	dest := newMovedEndpoint(t, "importer", asking, movedStep{incr, "-ERR rejected\r\n"}, asking, movedStep{incr, ""})
	redirect := movedStep{incr, fmt.Sprintf("-ASK %d %s\r\n", slot, dest.address)}
	src := newMovedEndpoint(t, "owner", redirect, redirect)
	c := newRedirectTestCluster()
	defer c.Close()
	n := newRedirectTestNode(src.address)
	c.nodes[src.address] = n
	c.slots[slot] = n
	c.nodes[dest.address] = newRedirectTestNode(dest.address)
	c.handleAskError = true
	_, err := common.Int(c.Do("INCRBY", key, "3"))
	require.ErrorContains(t, err, "rejected")
	require.Same(t, n, c.slots[slot])
	count, err := common.Int(c.Do("INCRBY", key, "3"))
	require.NoError(t, err)
	require.Equal(t, 3, count)
	src.checkCounter(t, 0)
	dest.checkCounter(t, 3, 3)
}
