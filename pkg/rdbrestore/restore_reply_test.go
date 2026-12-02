package rdbrestore

import (
	"bytes"
	"strings"
	"testing"

	"github.com/mgtv-tech/redis-GunYu/pkg/rdb"
	"github.com/mgtv-tech/redis-GunYu/pkg/redis/client"
)

type restoreReplyClient struct {
	client.Redis
	reply string
	calls int
	cmd   string
	args  []interface{}
}

func (c *restoreReplyClient) Do(cmd string, args ...interface{}) (interface{}, error) {
	c.calls++
	c.cmd = cmd
	c.args = args
	return c.reply, nil
}

func TestRestoreStringRequiresOK(t *testing.T) {
	for _, reply := range []string{"OK", "QUEUED"} {
		t.Run(reply, func(t *testing.T) {
			input := append([]byte("REDIS0011"), 0, 1, 'k', 1, 'v')
			loader := rdb.NewLoader(bytes.NewReader(input))
			if err := loader.Header(); err != nil {
				t.Fatalf("fixture header: %v", err)
			}
			entry, err := loader.Next()
			if err != nil || entry == nil {
				t.Fatalf("fixture entry = %v, err = %v", entry, err)
			}
			c := &restoreReplyClient{reply: reply}
			replay := RdbReplay{Client: c, RedisVersion: "7.4.1", EnableRestore: true, MaxProtoBulkLen: 1024}
			err = replay.Replay(entry)
			if c.calls != 1 || !strings.EqualFold(c.cmd, "RESTORE") || len(c.args) != 3 {
				t.Fatalf("want one RESTORE with 3 args, got %d calls, %q %v", c.calls, c.cmd, c.args)
			}
			key, ok := c.args[0].([]byte)
			if !ok || string(key) != "k" || c.args[1] != uint64(0) {
				t.Fatalf("unexpected key/TTL: %v", c.args[:2])
			}
			dump, ok := c.args[2].([]byte)
			if !ok || !bytes.HasPrefix(dump, []byte{0, 1, 'v'}) {
				t.Fatalf("unexpected dump: %v", c.args[2])
			}
			if reply == "OK" && err != nil {
				t.Fatalf("OK reply: %v", err)
			}
			if reply == "QUEUED" && (err == nil || !strings.Contains(err.Error(), reply)) {
				t.Fatalf("want error identifying %q reply, got %v", reply, err)
			}
		})
	}
}
