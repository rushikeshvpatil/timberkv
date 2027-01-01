package timberkv

import "math/rand/v2"

const maxlevel = 32

// randomLevel chooses a node height in [1, maxlevel] with p = 0.5 per extra level.
func randomlevel() int {
	lvl := 1
	for lvl < maxlevel && (rand.IntN(2) == 1) {
		lvl++
	}
	return lvl
}

// Node represents a single key-value (or tombstone) entry in the SkipList.
type Node struct {
	Key       string
	Value     string
	Tombstone bool
	Next      []*Node
}

// Skiplist is an in-memory sorted key-value MemTable tracking approximate byte size.
type Skiplist struct {
	head  *Node
	level int
	size  int
}

// NewSkipList creates an empty SkipList ready for inserts and lookups.
func NewSkipList() *Skiplist {
	return &Skiplist{
		head: &Node{
			Next: make([]*Node, maxlevel),
		},
		level: 1,
		size:  0,
	}
}

// Get retrieves the node for key if present (including tombstone entries).
func (s *Skiplist) Get(key string) (*Node, bool) {
	curr := s.head
	for i := s.level - 1; i >= 0; i-- {
		for curr.Next[i] != nil && curr.Next[i].Key < key {
			curr = curr.Next[i]
		}
	}

	curr = curr.Next[0]
	if curr != nil && curr.Key == key {
		return curr, true
	}
	return nil, false
}

// Put inserts or updates a key-value entry in the SkipList.
func (s *Skiplist) Put(key string, value string, tombstone bool) {
	curr := s.head
	updates := make([]*Node, maxlevel)
	for i := s.level - 1; i >= 0; i-- {
		for curr.Next[i] != nil && curr.Next[i].Key < key {
			curr = curr.Next[i]
		}
		updates[i] = curr
	}

	// If the key already exists, update its value and tombstone flag in place.
	if curr.Next[0] != nil && curr.Next[0].Key == key {
		s.size += len(value) - len(curr.Next[0].Value)
		curr.Next[0].Value = value
		curr.Next[0].Tombstone = tombstone
		return
	}

	currlevel := randomlevel()
	if currlevel > s.level {
		for i := s.level; i < currlevel; i++ {
			updates[i] = s.head
		}
		s.level = currlevel
	}
	newNode := &Node{
		Key:       key,
		Value:     value,
		Tombstone: tombstone,
		Next:      make([]*Node, currlevel),
	}
	for i := 0; i < currlevel; i++ {
		newNode.Next[i] = updates[i].Next[i]
		updates[i].Next[i] = newNode
	}
	s.size += len(key) + len(value)
}

// Delete marks key as deleted by storing a tombstone entry.
func (s *Skiplist) Delete(key string) {
	s.Put(key, "", true)
}

// Size returns the approximate byte size of keys and values stored in the SkipList.
func (s *Skiplist) Size() int {
	return s.size
}

// Empty reports whether the SkipList holds no entries (including tombstones).
func (s *Skiplist) Empty() bool {
	return s == nil || s.head.Next[0] == nil
}

// Entries returns all nodes in ascending key order.
func (s *Skiplist) Entries() []*Node {
	var entries []*Node
	for curr := s.head.Next[0]; curr != nil; curr = curr.Next[0] {
		entries = append(entries, curr)
	}
	return entries
}
