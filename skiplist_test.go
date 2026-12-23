package timberkv

import (
	"fmt"
	"math/rand/v2"
	"sort"
	"strings"
	"testing"
)

type oracleEntry struct {
	val       string
	tombstone bool
}

// assertSkiplistInvariants directly verifies the internal SkipList pointer graph
// across every active level (strict ordering, no cycles, and level-subset integrity).
func assertSkiplistInvariants(t *testing.T, sl *Skiplist) {
	t.Helper()

	if sl.level < 1 || sl.level > maxlevel {
		t.Fatalf("invalid skiplist level %d (must be in [1, %d])", sl.level, maxlevel)
	}

	// Lanes above s.level-1 must remain untouched (nil)
	for lvl := sl.level; lvl < maxlevel; lvl++ {
		if sl.head.Next[lvl] != nil {
			t.Fatalf("head.Next[%d] is non-nil above active level %d", lvl, sl.level)
		}
	}

	// Collect pointers on level 0 first; every upper lane must be a strict subset
	level0Ptrs := make(map[*Node]struct{})
	var prev *Node
	for curr := sl.head.Next[0]; curr != nil; curr = curr.Next[0] {
		if _, seen := level0Ptrs[curr]; seen {
			t.Fatalf("cycle detected on level 0 at key %q", curr.Key)
		}
		if prev != nil && prev.Key >= curr.Key {
			t.Fatalf("level 0 out of order: %q >= %q", prev.Key, curr.Key)
		}
		if len(curr.Next) < 1 || len(curr.Next) > sl.level {
			t.Fatalf("node %q has invalid Next slice len %d (s.level=%d)", curr.Key, len(curr.Next), sl.level)
		}
		level0Ptrs[curr] = struct{}{}
		prev = curr
	}

	// Verify each upper lane is strictly sorted, acyclic, and a subset of level 0
	for lvl := 1; lvl < sl.level; lvl++ {
		seen := make(map[*Node]struct{})
		var prevUp *Node
		for curr := sl.head.Next[lvl]; curr != nil; curr = curr.Next[lvl] {
			if _, dup := seen[curr]; dup {
				t.Fatalf("cycle detected on level %d at key %q", lvl, curr.Key)
			}
			if _, inL0 := level0Ptrs[curr]; !inL0 {
				t.Fatalf("node %q on level %d is missing from level 0", curr.Key, lvl)
			}
			if len(curr.Next) <= lvl {
				t.Fatalf("node %q on level %d has Next len %d", curr.Key, lvl, len(curr.Next))
			}
			if prevUp != nil && prevUp.Key >= curr.Key {
				t.Fatalf("level %d out of order: %q >= %q", lvl, prevUp.Key, curr.Key)
			}
			seen[curr] = struct{}{}
			prevUp = curr
		}
	}
}

func TestSkiplistEmpty(t *testing.T) {
	sl := NewSkipList()
	assertSkiplistInvariants(t, sl)

	if sl.Size() != 0 {
		t.Fatalf("expected empty skiplist size 0, got %d", sl.Size())
	}
	if entries := sl.Entries(); len(entries) != 0 {
		t.Fatalf("expected 0 entries, got %d", len(entries))
	}
	if node, ok := sl.Get("missing"); ok || node != nil {
		t.Fatalf("expected missing key lookup to return (nil, false), got (%+v, %v)", node, ok)
	}
}

// TestSkiplistRandomizedOracle runs 25,000 mixed Put/Delete/Overwrite/Get operations
// against a reference Go map as ground truth and checks Size(), Entries(), and pointer invariants.
func TestSkiplistRandomizedOracle(t *testing.T) {
	const (
		ops      = 25000
		keySpace = 1500 // small enough to cause heavy overwrites, deletes, and re-inserts
	)

	sl := NewSkipList()
	oracle := make(map[string]oracleEntry)
	expectedSize := 0
	rng := rand.New(rand.NewPCG(42, 99))

	for step := 0; step < ops; step++ {
		kIdx := rng.IntN(keySpace)
		key := fmt.Sprintf("k_%04d", kIdx)

		switch op := rng.IntN(100); {
		case op < 50: // 50% Put / Overwrite (varying lengths, including empty value)
			valLen := rng.IntN(256)
			val := strings.Repeat(string('a'+byte(rng.IntN(26))), valLen)
			if old, exists := oracle[key]; exists {
				expectedSize += len(val) - len(old.val)
			} else {
				expectedSize += len(key) + len(val)
			}
			oracle[key] = oracleEntry{val: val, tombstone: false}
			sl.Put(key, val, false)

		case op < 75: // 25% Delete (both existing and non-existing keys)
			if old, exists := oracle[key]; exists {
				expectedSize -= len(old.val)
			} else {
				expectedSize += len(key)
			}
			oracle[key] = oracleEntry{val: "", tombstone: true}
			sl.Delete(key)

		default: // 25% Point lookup verified against oracle
			got, ok := sl.Get(key)
			want, exists := oracle[key]
			if ok != exists {
				t.Fatalf("step %d key %q: Get ok=%v, oracle exists=%v", step, key, ok, exists)
			}
			if ok && (got.Value != want.val || got.Tombstone != want.tombstone) {
				t.Fatalf("step %d key %q: got (%q, tomb=%v), want (%q, tomb=%v)",
					step, key, got.Value, got.Tombstone, want.val, want.tombstone)
			}
		}

		if sl.Size() != expectedSize {
			t.Fatalf("step %d: Size()=%d, expected %d", step, sl.Size(), expectedSize)
		}

		// Periodically validate full multi-level structural invariants mid-run
		if step%2500 == 0 {
			assertSkiplistInvariants(t, sl)
		}
	}

	assertSkiplistInvariants(t, sl)

	// Final full comparison of Entries() against sorted oracle
	wantKeys := make([]string, 0, len(oracle))
	for k := range oracle {
		wantKeys = append(wantKeys, k)
	}
	sort.Strings(wantKeys)

	entries := sl.Entries()
	if len(entries) != len(wantKeys) {
		t.Fatalf("Entries len=%d, want %d", len(entries), len(wantKeys))
	}
	for i, k := range wantKeys {
		want := oracle[k]
		if entries[i].Key != k || entries[i].Value != want.val || entries[i].Tombstone != want.tombstone {
			t.Fatalf("entry[%d]: got (%q, %q, tomb=%v), want (%q, %q, tomb=%v)",
				i, entries[i].Key, entries[i].Value, entries[i].Tombstone, k, want.val, want.tombstone)
		}
	}
}

// TestSkiplistAdversarialInputs tests worst-case insertion orders, boundary/binary/UTF-8 keys,
// large payloads, and heavy hot-key pounding.
func TestSkiplistAdversarialInputs(t *testing.T) {
	t.Run("strictly ascending and descending orders", func(t *testing.T) {
		slAsc := NewSkipList()
		slDesc := NewSkipList()
		const n = 2000

		for i := 0; i < n; i++ {
			slAsc.Put(fmt.Sprintf("%05d", i), "v", false)
			slDesc.Put(fmt.Sprintf("%05d", n-1-i), "v", false)
		}
		assertSkiplistInvariants(t, slAsc)
		assertSkiplistInvariants(t, slDesc)

		ascEntries := slAsc.Entries()
		descEntries := slDesc.Entries()
		if len(ascEntries) != n || len(descEntries) != n {
			t.Fatalf("unexpected lengths: asc=%d desc=%d", len(ascEntries), len(descEntries))
		}
		for i := 0; i < n; i++ {
			if ascEntries[i].Key != descEntries[i].Key {
				t.Fatalf("mismatch at %d: asc=%q desc=%q", i, ascEntries[i].Key, descEntries[i].Key)
			}
		}
	})

	t.Run("prefix, null-byte, UTF-8, empty-value, and 64KB payloads", func(t *testing.T) {
		sl := NewSkipList()
		bigVal := strings.Repeat("X", 64*1024)

		cases := []struct {
			key       string
			val       string
			tombstone bool
		}{
			{"", "empty-key", false},
			{"\x00", "null-byte", false},
			{"a", "1", false},
			{"a\x00", "null-suffix", false},
			{"aa", "", false}, // empty value that is NOT a tombstone
			{"ab", bigVal, false},
			{"🔑", "emoji-key", false},
			{"日本語", "utf8-key", false},
		}

		for _, c := range cases {
			sl.Put(c.key, c.val, c.tombstone)
		}
		assertSkiplistInvariants(t, sl)

		for _, c := range cases {
			node, ok := sl.Get(c.key)
			if !ok || node.Value != c.val || node.Tombstone != c.tombstone {
				t.Fatalf("key %q: got (%q, tomb=%v, ok=%v), want (%q, tomb=%v)",
					c.key, node.Value, node.Tombstone, ok, c.val, c.tombstone)
			}
		}
	})

	t.Run("hot-key boundary pounding", func(t *testing.T) {
		sl := NewSkipList()
		sl.Put("aaa_first", "init", false)
		sl.Put("mmm_middle", "init", false)
		sl.Put("zzz_last", "init", false)

		hotKeys := []string{"aaa_first", "mmm_middle", "zzz_last"}
		for i := 0; i < 5000; i++ {
			k := hotKeys[i%len(hotKeys)]
			if i%4 == 0 {
				sl.Delete(k)
			} else {
				sl.Put(k, fmt.Sprintf("iter_%d", i), false)
			}
		}
		assertSkiplistInvariants(t, sl)
		if len(sl.Entries()) != 3 {
			t.Fatalf("expected exactly 3 keys after hot pounding, got %d", len(sl.Entries()))
		}
	})
}

func BenchmarkSkiplistPut(b *testing.B) {
	keys := make([]string, b.N)
	for i := 0; i < b.N; i++ {
		keys[i] = fmt.Sprintf("bench_key_%08d", i)
	}
	sl := NewSkipList()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sl.Put(keys[i], "some_benchmark_value_1234567890", false)
	}
}

func BenchmarkSkiplistGet(b *testing.B) {
	const count = 50000
	sl := NewSkipList()
	keys := make([]string, count)
	for i := 0; i < count; i++ {
		keys[i] = fmt.Sprintf("bench_key_%08d", i)
		sl.Put(keys[i], "some_benchmark_value_1234567890", false)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sl.Get(keys[i%count])
	}
}
