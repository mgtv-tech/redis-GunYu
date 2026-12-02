package syncer

import (
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/mgtv-tech/redis-GunYu/config"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/checkpoint"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
	"github.com/stretchr/testify/require"
)

// Interrupt each command of a successful migration once, then retry using the
// persisted mapping. The recovery offset must still describe the same write.
func TestNamespaceMigrationRetriesAtRedisBoundaries(t *testing.T) {
	for _, source := range []string{"plain", "latest", "frontier"} {
		t.Run(source, func(t *testing.T) {
			run := func(t *testing.T, failAt int) int {
				s := miniredis.RunT(t)
				c, err := client.NewRedis(config.RedisConfig{Type: config.RedisTypeStandalone, Addresses: []string{s.Addr()}})
				require.NoError(t, err)
				defer c.Close()
				name := "previous"
				mode := checkpoint.BisyncModeParallel
				if source != "plain" {
					name = checkpoint.BisyncCheckpointKeyPrefix + ":previous"
				}
				if source == "frontier" {
					mode = checkpoint.BisyncModeSync
				}
				require.NoError(t, checkpoint.SetCheckpointHash(c, "r", name))
				require.NoError(t, checkpoint.SetCheckpoint(c, &checkpoint.CheckpointInfo{Key: name, RunId: "r", Offset: 457, Version: config.Version}))
				switch source {
				case "latest":
					rec := &checkpoint.BisyncCommitRecord{RunID: "r", UnitSeq: 3, EndOffset: 457, StartOffset: 400, Version: config.Version}
					_, err = c.Do("HSET", append([]interface{}{checkpoint.BisyncLatestCheckpointKey(name, checkpoint.BisyncSlotTag(0))}, rec.HashArgs()...)...)
					require.NoError(t, err)
				case "frontier":
					require.NoError(t, checkpoint.SaveBisyncFrontierSnapshot(c, checkpoint.BisyncFrontierKey(name), &checkpoint.BisyncFrontierSnapshot{RunID: "r", UnitSeq: 3, Offset: 457, Version: config.Version}))
				}
				require.NoError(t, s.Set("order:total", "23"))
				var count atomic.Int32
				s.Server().SetPreHook(func(p *server.Peer, cmd string, args ...string) bool {
					if int(count.Add(1)) == failAt {
						p.WriteError("ERR migration interrupted")
						return true
					}
					if strings.EqualFold(cmd, "info") {
						p.WriteBulk("# Keyspace\r\ndb0:keys=3,expires=0\r\n")
						return true
					}
					return false
				})
				migrate := func() (string, error) {
					return newTestSyncerForCheckpointMigration().resolveBisyncCheckpointNameWithClient(c, []string{"r"}, mode, []uint16{0})
				}
				selected, err := migrate()
				commands := int(count.Load())
				if failAt > 0 {
					require.GreaterOrEqual(t, commands, failAt)
				}
				if err != nil {
					require.Positive(t, failAt)
					require.Empty(t, selected)
					c, err = client.NewRedis(config.RedisConfig{Type: config.RedisTypeStandalone, Addresses: []string{s.Addr()}})
					require.NoError(t, err)
					defer c.Close()
					selected, err = migrate()
				}
				require.NoError(t, err)
				require.NotEqual(t, name, selected)
				require.Equal(t, selected, s.HGet(config.CheckpointKeyHashKey, "r"))
				require.Equal(t, "457", s.HGet(selected, "r_offset"))
				verify, err := client.NewRedis(config.RedisConfig{Type: config.RedisTypeStandalone, Addresses: []string{s.Addr()}})
				require.NoError(t, err)
				defer verify.Close()
				saved, ok, err := checkpoint.LoadBisyncNamespaceMode(verify, selected)
				require.NoError(t, err)
				require.True(t, ok)
				require.Equal(t, mode, saved)
				v, err := s.Get("order:total")
				require.NoError(t, err)
				require.Equal(t, "23", v)
				return commands
			}
			total := run(t, 0)
			for i := 1; i <= total; i++ {
				t.Run(fmt.Sprintf("interrupt_%02d", i), func(t *testing.T) { run(t, i) })
			}
		})
	}
}
