package store

import (
	"slices"
	"sort"
)

// keyIndex stores references to the map's keys in sorted, nonempty blocks.
// Inserting or removing a key shifts only its block, except when blocks
// split or merge. The caller holds the same lock as for the map.
type keyIndex struct {
	blocks [][]string
}

const blockSize = 256

// lowerBound finds the first key >= k, or (len(blocks), 0) past the end.
func (idx *keyIndex) lowerBound(k string) (int, int) {
	i := sort.Search(len(idx.blocks), func(i int) bool {
		block := idx.blocks[i]
		return block[len(block)-1] >= k
	})
	if i == len(idx.blocks) {
		return i, 0
	}
	j, _ := slices.BinarySearch(idx.blocks[i], k)
	return i, j
}

// insert is called only when a key is first added to the map.
func (idx *keyIndex) insert(k string) {
	i, j := idx.lowerBound(k)
	if i == len(idx.blocks) {
		if i == 0 || len(idx.blocks[i-1]) == blockSize {
			idx.blocks = append(idx.blocks, []string{k})
			return
		}
		i--
		j = len(idx.blocks[i])
	}
	block := slices.Insert(idx.blocks[i], j, k)
	if len(block) <= blockSize {
		idx.blocks[i] = block
		return
	}
	mid := len(block) / 2
	right := slices.Clone(block[mid:])
	idx.blocks[i] = slices.Delete(block, mid, len(block))
	idx.blocks = slices.Insert(idx.blocks, i+1, right)
}

// remove is called only for an existing key. Leave room in a merged
// block so alternating inserts and deletes don't keep splitting it.
func (idx *keyIndex) remove(k string) {
	i, j := idx.lowerBound(k)
	block := slices.Delete(idx.blocks[i], j, j+1)
	if len(block) == 0 {
		idx.blocks = slices.Delete(idx.blocks, i, i+1)
		return
	}
	idx.blocks[i] = block
	if len(block) >= blockSize/4 || len(idx.blocks) == 1 {
		return
	}
	if i == len(idx.blocks)-1 {
		i--
	}
	left, right := idx.blocks[i], idx.blocks[i+1]
	if len(left)+len(right) <= 3*blockSize/4 {
		idx.blocks[i] = append(left, right...)
		idx.blocks = slices.Delete(idx.blocks, i+1, i+2)
	}
}
