# Skip List Deep Dive — MemTable Internals

How the MemTable's skip list works, traced through the actual DucklingDB implementation in `internal/storage/lsm/memtable.go`.

---

## Why a skip list?

We need a sorted map with O(log n) insert, delete, and lookup. The alternatives:

| Structure | O(log n)? | Complexity |
|-----------|-----------|------------|
| Sorted array | Lookup yes, insert no (O(n) shift) | Simple |
| Red-black tree | Yes | Rotations, color rules, many edge cases |
| Skip list | Yes (expected) | Coin flips, linked-list splicing — much simpler |

A skip list trades deterministic guarantees for simplicity. It achieves O(log n) *on average* through randomization, with no rebalancing code at all.

---

## The core idea

Start with a sorted linked list (O(n) search). Add **express lanes** — higher levels that skip over nodes, so you can binary-search-like traverse from the top down.

```
Level 3:  HEAD ---------------------------------> k -> nil
Level 2:  HEAD -----------> c -----------------> k -> nil
Level 1:  HEAD -----------> c ------> f -------> k -> nil
Level 0:  HEAD ----> a ---> c ------> f -------> k -> nil
```

Search for `f`: start at the top-left, walk right until you'd overshoot, drop down, repeat. Same idea as highway exit ramps.

---

## Data structures

### memNode — a single key-value entry

```go
type memNode struct {
    key       []byte
    value     []byte
    tombstone bool          // true = this key was deleted
    backward  *memNode      // level-0 back pointer (for Prev iteration)
    levels    []memLevel    // forward pointers, one per level this node participates in
}

type memLevel struct {
    forward *memNode        // "next node at this level"
}
```

The `levels` slice length IS the node's height. A node with `levels = make([]memLevel, 3)` participates in levels 0, 1, and 2.

### MemTable — the skip list container

```go
type MemTable struct {
    head   *memNode    // sentinel node — never holds real data, always has 16 levels
    tail   *memNode    // rightmost node (for reverse iteration)
    level  int         // current max active height (starts at 1)
    length int         // number of entries
    size   int         // total bytes of keys + values (for flush threshold)
    frozen bool        // once true, rejects all mutations
}
```

### Pointer structure in memory

For nodes `a` (height 1), `c` (height 2), `k` (height 3):

```
         head                     a                c                k
    ┌────────────┐          ┌──────────┐     ┌──────────┐     ┌──────────┐
    │ levels[15] │->nil     │          │     │          │     │          │
    │ ...        │          │          │     │          │     │          │
    │ levels[2]  │─────────────────────────────────────────-->│ levels[2]│->nil
    │ levels[1]  │──────────────────────────>│ levels[1]│────>│ levels[1]│->nil
    │ levels[0]  │─────────>│ levels[0]│───>│ levels[0]│────>│ levels[0]│->nil
    └────────────┘          └──────────┘     └──────────┘     └──────────┘
                            backward: nil    backward: a      backward: c
                                                                   ^
                                                              tail ┘
```

Key observations:
- `head` always has `maxMemTableLevel` (16) levels — fixed anchor for all searches
- `head` has no key/value — it's a sentinel
- `backward` pointers only exist at level 0, forming a doubly-linked list
- Higher levels skip more nodes — that's where the speed comes from

---

## randomLevel() — the coin flip

```go
func randomLevel() int {
    level := 1
    for level < maxMemTableLevel && rand.Intn(2) == 1 {
        level++
    }
    return level
}
```

Each node starts at height 1. Flip a coin: heads → promote, tails → stop.

| Height | Probability | Fraction of nodes |
|--------|------------|-------------------|
| 1      | 1/2        | ~50%              |
| 2      | 1/4        | ~25%              |
| 3      | 1/8        | ~12.5%            |
| 4      | 1/16       | ~6.25%            |
| k      | 1/2^k      | halves each level |

This geometric distribution means each level has roughly half the nodes of the level below — exactly what you need for O(log n) search. No rebalancing needed; probability handles it.

---

## findPath(key) — the search algorithm

This is the core of every operation. Both `Put`, `Get`, and `Delete` call it first.

```go
func (m *MemTable) findPath(key []byte) ([]*memNode, *memNode) {
    update := make([]*memNode, maxMemTableLevel)
    x := m.head
    for level := m.level - 1; level >= 0; level-- {
        for x.levels[level].forward != nil && bytes.Compare(x.levels[level].forward.key, key) < 0 {
            x = x.levels[level].forward
        }
        update[level] = x
    }

    next := x.levels[0].forward
    if next != nil && bytes.Equal(next.key, key) {
        return update, next
    }
    return update, nil
}
```

### What it returns

- `update[i]` = the last node at level `i` whose key < target. These are the **predecessors** needed for insertion.
- Second return = the exact match node, or nil if the key doesn't exist.

### The algorithm: top-down, left-to-right

At each level:
1. Move right while the next node's key is still < target
2. Stop when moving would overshoot (next key >= target)
3. Record current position as predecessor for this level
4. Drop down one level (continue from the SAME position, not from HEAD)

### Traced example: findPath("f")

```
Level 2:  HEAD -----------> c -----------------> k -> nil
Level 1:  HEAD -----------> c ------> f -------> k -> nil
Level 0:  HEAD ----> a ---> c ------> f -------> k -> nil
```

**Level 2**: `x = HEAD`. Forward is `c`. `"c" < "f"`? Yes → `x = c`. Forward is `k`. `"k" < "f"`? No → stop. `update[2] = c`.

**Level 1**: `x = c` (CARRIED from level 2, not reset to HEAD). Forward is `f`. `"f" < "f"`? No → stop. `update[1] = c`.

**Level 0**: `x = c` (carried). Forward is `f`. `"f" < "f"`? No → stop. `update[0] = c`.

Check: `c.levels[0].forward = f_node`. `"f" == "f"`? Yes → return `(update, f_node)`.

### Why carrying x downward is correct and gives O(log n)

At the end of level 2, we know `x = c` and everything left of `c` is < target. When we drop to level 1, level 1 has MORE nodes between `c` and the next level-2 node — but no nodes BEFORE `c` that we'd need to revisit. So starting from `c` is both safe and optimal.

If we restarted from HEAD at each level, the cost would be O(n) per level × O(log n) levels = O(n log n). By carrying `x`, each level only does ~2 comparisons on average (scanning nodes not visible at the level above):

```
Total ≈ 2 × log₂(n) = O(log n)
```

---

## insertNode(node, update) — splicing in a new node

After `findPath` gives us the predecessor array, insertion is just linked-list splicing at each level.

```go
func (m *MemTable) insertNode(node *memNode, update []*memNode) {
    nodeLevel := len(node.levels)
```

### Step 1: Extend height if needed

```go
    if nodeLevel > m.level {
        for level := m.level; level < nodeLevel; level++ {
            update[level] = m.head    // new upper levels have no predecessor yet
        }
        m.level = nodeLevel
    }
```

If the new node is taller than any existing node, upper levels don't have predecessors from `findPath` (those levels didn't exist). Set them to `head`.

### Step 2: Wire forward pointers (the core splice)

```go
    for level := 0; level < nodeLevel; level++ {
        node.levels[level].forward = update[level].levels[level].forward   // new → old successor
        update[level].levels[level].forward = node                         // predecessor → new
    }
```

At each level, this is a standard linked-list insert:

```
Before:  predecessor ──────────────> successor
After:   predecessor ──> NEW ──────> successor
```

### Step 3: Wire backward pointer (level 0 only)

```go
    if update[0] == m.head {
        node.backward = nil       // new node is first real node
    } else {
        node.backward = update[0] // point back to level-0 predecessor
    }
```

### Step 4: Fix successor's backward pointer

```go
    if node.levels[0].forward != nil {
        node.levels[0].forward.backward = node   // old successor now points back to us
    } else {
        m.tail = node                            // we're the new rightmost node
    }
```

### Traced example: inserting d (height 2)

Starting state and `update = [c, c, c, HEAD, ...]`:

```
Before:
  Level 1:  HEAD ---------> c ------> f -------> k -> nil
  Level 0:  HEAD ----> a -> c ------> f -------> k -> nil
                       bk:nil bk:a     bk:c       bk:f

Splice at level 0:
  d.levels[0].forward = c.levels[0].forward  →  d.forward = f
  c.levels[0].forward = d                    →  c.forward = d

Splice at level 1:
  d.levels[1].forward = c.levels[1].forward  →  d.forward = f
  c.levels[1].forward = d                    →  c.forward = d

Backward: d.backward = c (update[0])
Fix successor: f.backward = d (was c)

After:
  Level 1:  HEAD ---------> c -> d -> f -------> k -> nil
  Level 0:  HEAD ----> a -> c -> d -> f -------> k -> nil
                       bk:nil bk:a bk:c bk:d     bk:f
```

---

## Put(key, value) — two cases

```go
func (m *MemTable) Put(key, value []byte) {
    update, found := m.findPath(key)
```

**Case 1 — Key exists**: update in place, no structural change.

```go
    if found != nil {
        oldValueLen := len(found.value)
        wasTombstone := found.tombstone
        found.value = value
        found.tombstone = false
        m.size += len(value) - oldValueLen
        if wasTombstone {
            m.size += len(key)  // tombstone only counted key; live entry counts key+value
        }
        return
    }
```

**Case 2 — Key is new**: create node with random height, splice in.

```go
    node := newMemNode(randomLevel(), key, value, false)
    m.insertNode(node, update)
    m.size += len(key) + len(value)
```

---

## Delete(key) — tombstone semantics

```go
func (m *MemTable) Delete(key []byte) {
    update, found := m.findPath(key)
    if found != nil {
        if found.tombstone { return }   // already deleted
        m.size -= len(found.value)
        found.value = nil
        found.tombstone = true
        return
    }
    // Key doesn't exist — insert a tombstone anyway
    node := newMemNode(randomLevel(), key, nil, true)
    m.insertNode(node, update)
    m.size += len(key)
}
```

Why insert a tombstone for a key that doesn't exist? Because the key might exist in an older SSTable on disk. The tombstone in the MemTable must be present to **shadow** that older value during reads.

---

## Get(key) — point lookup

```go
func (m *MemTable) Get(key []byte) ([]byte, bool, bool) {
    _, found := m.findPath(key)
    if found == nil          { return nil, false, false }   // not in MemTable
    if found.tombstone       { return nil, true, true }     // deleted
    return found.value, true, false                         // live value
}
```

Returns `(value, found, isTombstone)`. The three-way return lets the caller distinguish "not here" from "here but deleted" — critical for the LSM read path where a tombstone must stop the search into older SSTables.

---

## Iteration — riding the level-0 chain

The iterator is trivial because all the complexity was handled during insertion.

```go
func (it *MemTableIterator) Next() bool {
    it.curr = it.curr.levels[0].forward   // follow level-0 forward pointer
    return it.Valid()
}

func (it *MemTableIterator) Prev() bool {
    it.curr = it.curr.backward            // follow backward pointer
    return it.Valid()
}
```

`Seek(key)` uses the same top-down search as `findPath` to jump to the right position in O(log n), then `Next`/`Prev` are O(1) per step.

---

## Size tracking rules

| Event | Size change |
|-------|-------------|
| Put new key | `+len(key) + len(value)` |
| Overwrite existing key | `+len(newValue) - len(oldValue)` |
| Revive tombstone (Put over deleted key) | `+len(value) + len(key)` (key wasn't counted in tombstone) |
| Delete existing key | `-len(value)` (key stays counted) |
| Delete non-existent key (new tombstone) | `+len(key)` |

The size is used by `LSMEngine.maybeFlushLocked()` to decide when the MemTable should be flushed to an SSTable (default threshold: 4 MiB).

---

## Complexity summary

| Operation | Time | Space |
|-----------|------|-------|
| findPath / Get | O(log n) expected | O(1) working, O(16) for update array |
| Put (new) | O(log n) expected | O(levels) for the new node |
| Put (overwrite) | O(log n) expected | O(1) — in-place update |
| Delete | O(log n) expected | O(1) if exists, O(levels) if new tombstone |
| Next / Prev | O(1) | O(1) |
| Seek | O(log n) expected | O(1) |
| Space overall | — | O(n) expected (~2 pointers per node on average) |

"Expected" means averaged over the random level choices. Worst case is O(n) if every node gets height 1, but this is astronomically unlikely for large n.
