package timberkv

import "math/rand/v2"

const maxlevel = 32

//Number of level decider of a node in skiplist
func randomlevel() int {
	lvl := 1
	for lvl < maxlevel && (rand.IntN(2) == 1) {
		lvl++
	}
	return lvl
}

// individual node structure
type Node struct {
	Key       string
	Value     string
	Tombstone bool
	Next      []*Node
}

// Skiplist structure containing the head node, current level, and size
type Skiplist struct {
	head  *Node
	level int
	size  int
}

// Creates a new skiplist instance
func NewSkipList() *Skiplist {
	return &Skiplist{
		head: &Node{
			Next: make([]*Node, maxlevel),
		},
		level: 1,
		size:  0,
	}
}

// Retrieves a node by key from the skiplist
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

// Inserts a key-value pair into the skiplist
func (s *Skiplist) Put(key string, value string, Tombstone bool) {
	curr := s.head
	updates := make([]*Node, maxlevel)
	for i := s.level - 1; i >= 0; i-- {
		for curr.Next[i] != nil && curr.Next[i].Key < key {
			curr = curr.Next[i]
		}
		updates[i] = curr
	}

	// If the key already exists, update its value and tombstone status
	if curr.Next[0] != nil && curr.Next[0].Key == key {
		s.size += len(value) - len(curr.Next[0].Value)
		curr.Next[0].Value = value
		curr.Next[0].Tombstone = Tombstone
		return
	} else if curr.Next[0] == nil || curr.Next[0].Key > key {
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
			Tombstone: Tombstone,
			Next:      make([]*Node, currlevel),
		}
		// Insert the new node into the skiplist
		for i := 0; i < currlevel; i++ {
			newNode.Next[i] = updates[i].Next[i]
			updates[i].Next[i] = newNode
		}
		s.size += len(key) + len(value)
	}

}

// Deletes a key from the skiplist by marking it as a tombstone
func (s *Skiplist) Delete(key string) {
	s.Put(key, "", true)
}

// Returns the number of entries in the skiplist
func (s *Skiplist) Size() int {
	return s.size
}

// Lists all entries in the skiplist
func (s *Skiplist) Entries() []*Node {
	var entries []*Node
	for curr := s.head.Next[0]; curr != nil; curr = curr.Next[0] {
		entries = append(entries, curr)
	}
	return entries
}
