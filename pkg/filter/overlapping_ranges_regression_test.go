package filter

import (
	"testing"

	"github.com/mgtv-tech/redis-GunYu/pkg/redis"
	"github.com/stretchr/testify/require"
)

func TestOverlappingSlotRangesKeepUnion(t *testing.T) {
	key := []byte("account:{invoice}")
	slot := redis.KeyToSlot(string(key))
	require.Greater(t, slot, uint16(4))
	for _, tc := range []struct {
		name   string
		ranges [][]uint16
	}{
		{"single", [][]uint16{{0, slot}}},
		{"nested", [][]uint16{{0, slot}, {1, 2}, {3, 4}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := [][]byte{key, []byte("1")}
			for _, deny := range []bool{false, true} {
				f := new(RedisKeyFilter)
				if deny {
					f.InsertSlotBlackList(tc.ranges)
				} else {
					f.InsertSlotWhiteList(tc.ranges)
				}
				_, reject := f.FilterCmdKey("INCRBY", args)
				if reject != deny {
					t.Errorf("slot=%d ranges=%v blacklist=%t INCRBY reject=%t, want %t", slot, tc.ranges, deny, reject, deny)
				}
			}
		})
	}
}

func TestSlotRangeUnionMatchesLinearSearch(t *testing.T) {
	intervals := []Range{{16383, 16383}, {700, 900}, {650, 730}, {3, 4}, {1, 2}, {0, 5}, {0, 5}, {700, 950}, {950, 950}, {952, 961}, {951, 952}, {5, 4}, {65535, 65535}}
	list := NewRangeList()
	for i, interval := range intervals {
		list.InsertSlotInList(interval.Left, interval.Right)
		for slot := uint16(0); slot < 16384; slot++ {
			want := false
			for _, r := range intervals[:i+1] {
				if r.Left <= slot && slot <= r.Right {
					want = true
					break
				}
			}
			if list.contains(slot) != want {
				t.Fatalf("after inserting %v: slot %d, want %t", interval, slot, want)
			}
		}
	}
}
