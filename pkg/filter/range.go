package filter

import (
	"sort"

	"github.com/mgtv-tech/redis-GunYu/pkg/redis"
)

type Range struct {
	Left, Right uint16
}

// list contains sorted, disjoint closed intervals.
type RangeList struct {
	list []Range
}

func NewRangeList() *RangeList { return &RangeList{} }

func (rl *RangeList) IsSlotInList(key string) bool {
	return rl.contains(redis.KeyToSlot(key))
}

func (rl *RangeList) contains(slot uint16) bool {
	i := sort.Search(len(rl.list), func(i int) bool { return rl.list[i].Right >= slot })
	return i < len(rl.list) && rl.list[i].Left <= slot
}

func (rl *RangeList) InsertSlotInList(left, right uint16) {
	if left > right {
		return
	}
	first := sort.Search(len(rl.list), func(i int) bool { return rl.list[i].Right >= left })
	end := first
	for end < len(rl.list) && rl.list[end].Left <= right {
		end++
	}
	if end == first {
		rl.list = append(rl.list, Range{})
		copy(rl.list[first+1:], rl.list[first:])
	} else {
		if rl.list[first].Left < left {
			left = rl.list[first].Left
		}
		if rl.list[end-1].Right > right {
			right = rl.list[end-1].Right
		}
		rl.list = append(rl.list[:first+1], rl.list[end:]...)
	}
	rl.list[first] = Range{Left: left, Right: right}
}
