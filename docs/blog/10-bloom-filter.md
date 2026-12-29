# Bloom Filters — Avoiding Pointless Disk Reads

How a probabilistic data structure saves the LSM engine from searching every SSTable on every Get.

---

## The problem

After several flushes, the LSM engine has multiple SSTables on disk. When `Get("user:999")` is called and the key isn't in the MemTable, we search SSTables newest-to-oldest:

```
Get("user:999")
  sst-000019  →  binary search (10 disk reads)  →  not found
  sst-000018  →  binary search (10 disk reads)  →  not found
  sst-000017  →  binary search (10 disk reads)  →  not found
  ...
  sst-000000  →  binary search (10 disk reads)  →  FOUND
```

Each SSTable's binary search does `ceil(log2(n))` disk reads. For 1000 records that's ~10 seeks per table. With 20 SSTables, a lookup for a key in the oldest table costs **~~200 disk reads**, 190 of which were wasted.

The key insight: for any given key, **most SSTables don't have it**. Each table holds a slice of the keyspace. We need a fast way to answer "is this key definitely NOT in this table?" without touching disk.

---

## What a bloom filter is

A bloom filter is a space-efficient data structure that answers one question:

> **"Is this element in the set?"**

With two possible answers:

- **"Definitely not"** — guaranteed correct. Trust it absolutely.
- **"Maybe"** — could be a false positive. You have to check.

It can never say "definitely not" when the key IS there (no false negatives). It CAN say "maybe" when the key ISN'T there (false positives), but with a tunable probability.

---

## How it works

### The structure

A bloom filter is a **bit array** of `m` bits, all initialized to 0, plus `k` independent hash functions.

```
Bit array (m = 16 bits):
Index:  0  1  2  3  4  5  6  7  8  9 10 11 12 13 14 15
Value: [0  0  0  0  0  0  0  0  0  0  0  0  0  0  0  0]
```

### Add(key)

Hash the key with all `k` hash functions. Each produces an index into the bit array. Set those bits to 1.

Example: `Add("alice")` with k=3 hash functions producing indices 2, 7, 11:

```
Index:  0  1  2  3  4  5  6  7  8  9 10 11 12 13 14 15
Value: [0  0  1  0  0  0  0  1  0  0  0  1  0  0  0  0]
               ^                 ^              ^
            hash1=2          hash2=7        hash3=11
```

`Add("bob")` with hashes 3, 7, 14:

```
Index:  0  1  2  3  4  5  6  7  8  9 10 11 12 13 14 15
Value: [0  0  1  1  0  0  0  1  0  0  0  1  0  0  1  0]
                  ^              ^                 ^
              hash1=3        hash2=7(already 1) hash3=14
```

### MayContain(key)

Hash the key with the same `k` functions. Check if ALL the corresponding bits are 1.

`MayContain("alice")` → check bits 2, 7, 11 → all are 1 → **"maybe"** (correct, she's in the set)

`MayContain("charlie")` → suppose hashes give 2, 5, 14 → bit 5 is 0 → **"definitely not"**

`MayContain("dave")` → suppose hashes give 3, 7, 14 → all are 1 → **"maybe"** (FALSE POSITIVE — dave was never added, but his hash positions overlap with alice's and bob's)

### Why false positives happen but false negatives can't

- **No false negatives**: When we added a key, we set its bits. Those bits are never cleared. So if the key was added, all its bits are still 1.
- **False positives**: Different keys can hash to the same positions. As the filter fills up, more bits are 1, and it becomes more likely that a random key's positions are all 1 by coincidence.

---

## The math — choosing m and k

The false positive rate depends on three things:

- `n` — number of keys added
- `m` — size of the bit array (in bits)
- `k` — number of hash functions

The optimal configuration (from [Bloom filter - Wikipedia](http://en.wikipedia.org/wiki/Bloom_filter)):

```
Optimal bits per entry:   m/n = -ln(errorRate) / ln(2)²
Optimal hash functions:   k   = (m/n) × ln(2)
```

For a 1% false positive rate (`errorRate = 0.01`):

```
bits per entry = -ln(0.01) / ln(2)² = 4.605 / 0.480 ≈ 9.6 bits per key
hash functions = 9.6 × 0.693 ≈ 7
```

So for 100,000 keys at 1% error:

- Bit array: 100,000 × 9.6 = 960,000 bits ≈ **117 KB**
- Hash functions: 7

That's 117 KB of memory to potentially skip megabytes of disk I/O.

| Error rate | Bits per key | Hash functions | 100K keys size |
| ---------- | ------------ | -------------- | -------------- |
| 10%        | 4.8          | 3              | 59 KB          |
| 1%         | 9.6          | 7              | 117 KB         |
| 0.1%       | 14.4         | 10             | 176 KB         |
| 0.01%      | 19.2         | 13             | 234 KB         |

---

## The hash trick — k hashes from one call

A naive implementation calls k different hash functions per key. But hash functions are expensive. The standard optimization: compute ONE hash that produces two 64-bit values, then derive k positions from them:

```
hash_i(key) = (a + b × i) % m     for i = 0, 1, ..., k-1
```

Where `a` and `b` come from a single 128-bit hash (e.g. Murmur3).

This is the approach used in our rogo project (`/Users/duchoang/Projects/rogo/internal/data_structure/bloom.go`):

```go
func (b *Bloom) CalcHash(entry string) HashValue {
    hasher := murmur3.New128WithSeed(ABigSeed)
    hasher.Write([]byte(entry))
    x, y := hasher.Sum128()
    return HashValue{a: x, b: y}
}

func (b *Bloom) Add(entry string) {
    initHash := b.CalcHash(entry)
    for i := 0; i < b.Hashes; i++ {
        hash := (initHash.a + initHash.b*uint64(i)) % b.bits
        bytePos := hash >> 3           // divide by 8 to get byte index
        b.bf[bytePos] |= 1 << (hash % 8) // set the bit within that byte
    }
}
```

One Murmur3 call → two 64-bit values → k hash positions via arithmetic. This was proven to have the same false positive rate as k truly independent hash functions (Kirsch & Mitzenmacker, 2006).

---

## Bit array operations

The bit array is stored as a `[]uint8` (byte slice). To map a bit position to storage:

```
Bit position 19:
  Byte index = 19 / 8 = 2       (or: 19 >> 3)
  Bit within byte = 19 % 8 = 3

  byte[2]:   bit7 bit6 bit5 bit4 bit3 bit2 bit1 bit0
                                    ^
                                  position 3
```

**Set a bit:**

```go
bf[bytePos] |= 1 << (hash % 8)
```

**Check a bit:**

```go
(bf[bytePos] & (1 << (hash % 8))) == 0   // true means bit is NOT set
```

---

## What we reuse from rogo, what we change for DucklingDB

The rogo bloom filter is a clean implementation that we can learn from. The core algorithm (double hashing, bit array, optimal parameter calculation) is exactly what DucklingDB needs.

**What's the same:**

- Bit array with `[]uint8` storage
- Double hashing trick: one Murmur3 → k positions via `(a + b*i) % bits`
- Optimal parameter formulas from Wikipedia

**What changes for DucklingDB:**

- **Input type**: rogo hashes `string`, DucklingDB hashes `[]byte` (keys are byte slices, not strings)
- **No external dependency**: DucklingDB targets zero deps for the storage engine. We'll use Go's built-in `hash/fnv` or implement a simple hash instead of importing `spaolacci/murmur3`. FNV is in the standard library and is fast enough for bloom filters.
- **Serialization**: rogo's bloom filter lives in memory only. DucklingDB needs to serialize the bloom filter into the SSTable file (so it's loaded when the SSTable is opened) and deserialize on read.
- **Integration point**: rogo exposes bloom filter as a Redis command (`BF.ADD`, `BF.EXISTS`). DucklingDB integrates it inside `SSTableWriter.Finish()` (write) and `SSTableReader.Get()` (check before binary search).
- **Immutability**: rogo's filter supports ongoing `Add` calls. DucklingDB's filter is built once during SSTable flush and never modified — it's written to disk and loaded read-only.

---

## Where it fits in the SSTable file

Current SSTable layout:

```
┌──────────────────────────────┐
│  Data records                │
├──────────────────────────────┤
│  Offset index                │
├──────────────────────────────┤
│  Footer (16 bytes)           │
│    record_count: 8           │
│    index_offset: 8           │
└──────────────────────────────┘
```

With bloom filter added:

```
┌──────────────────────────────┐
│  Data records                │
├──────────────────────────────┤
│  Offset index                │
├──────────────────────────────┤
│  Bloom filter data           │  ← NEW: the bit array
├──────────────────────────────┤
│  Footer (32 bytes)           │  ← EXTENDED
│    record_count: 8           │
│    index_offset: 8           │
│    bloom_offset: 8           │  ← NEW: where bloom data starts
│    bloom_num_hashes: 4       │  ← NEW: k value for hash computation
│    bloom_num_bits: 4         │  ← NEW: m value (bit array size)
└──────────────────────────────┘
```

**On write** (`SSTableWriter.Finish()`):

1. For each key added, also add it to an in-memory bloom filter
2. After writing the offset index, write the bloom filter's bit array
3. Write the extended footer with bloom metadata

**On open** (`OpenSSTable()`):

1. Read the footer to get bloom offset, num_hashes, num_bits
2. Load the bloom bit array into memory (tiny — ~10 bits per key)

**On read** (`SSTableReader.Get()`):

1. Check `bloom.MayContain(key)`
2. If "definitely not" → return immediately, skip binary search
3. If "maybe" → proceed with binary search as before

---

## Expected impact

For a workload where most `Get` calls hit a key that exists in only one SSTable out of 20:

| Metric                           | Before | After             |
| -------------------------------- | ------ | ----------------- |
| SSTables binary-searched per Get | ~20    | ~1-2              |
| Disk reads per Get (worst case)  | ~200   | ~10-20            |
| Extra memory per SSTable         | 0      | ~10 bits/key      |
| False positive rate              | N/A    | 1% (configurable) |

The bloom filter turns an O(S × log N) problem (S = number of SSTables, N = records per table) into O(log N) for the common case.

---

## Implementation walkthrough — DucklingDB code trace

### Data structure and sizing

```go
type BloomFilter struct {
    bits      []byte   // the bit array
    numBits   uint32   // total bits in the array
    numHashes uint32   // how many hash positions per key
}
```

`NewBloomFilter(numKeys, falsePositiveRate)` applies the formulas directly:

```
bitsPerKey  = -ln(errorRate) / ln(2)²   →  for 1%: -ln(0.01) / 0.4805 ≈ 9.6 bits/key
numBits     = ceil(numKeys × bitsPerKey), rounded up to next multiple of 8
numHashes   = ceil(bitsPerKey × ln(2))  →  9.6 × 0.693 ≈ 7
```

For 1000 keys at 1% FP: ~1,200 bytes of bits, 7 hash probes per lookup.

### The hash trick — why two prefixes

We need k independent hash functions but want to avoid k expensive hash calls. The double hashing trick:

```go
func bloomHash(key []byte) (uint64, uint64) {
    h1 := fnv.New64a()
    h1.Write([]byte{0x01})   // prefix diverges internal FNV state
    h1.Write(key)

    h2 := fnv.New64a()
    h2.Write([]byte{0x02})   // different prefix → independent output
    h2.Write(key)

    return h1.Sum64(), h2.Sum64()
}
```

Why not `fnv.New64()` + `fnv.New64a()`? Both start from zero — their outputs are still correlated even though they use different primes. Prepending different bytes changes the FNV state *before* the key is processed, making `h1` and `h2` genuinely independent.

Then: `hash_i = (a + b×i) % numBits` for i = 0..numHashes-1. One real hash call, k virtual independent positions. This is Kirsch-Mitzenmacher (2006), the same technique used in the rogo implementation.

### Add and MayContain — bit operations traced

Concrete example: `numBits = 16`, `numHashes = 3`, key `"dog"`, `bloomHash` gives `a=41, b=17`.

```
i=0: pos = (41 + 17×0) % 16 = 41 % 16 = 9   → set bit 9
i=1: pos = (41 + 17×1) % 16 = 58 % 16 = 10  → set bit 10
i=2: pos = (41 + 17×2) % 16 = 75 % 16 = 11  → set bit 11
```

Bit to byte mapping: `pos >> 3` = byte index, `pos % 8` = bit within that byte.

```go
// Add: OR to set the bit
bf.bits[pos>>3] |= 1 << (pos % 8)

// MayContain: AND to check — short-circuit on first zero
if bf.bits[pos>>3] & (1<<(pos%8)) == 0 { return false }
```

`MayContain` returns `false` the instant any bit is 0. If all bits are 1, returns `true` (may be a false positive). False negatives are structurally impossible: added keys' bits are set and never cleared.

### Serialization format

```
[numBits:4][numHashes:4][bit_array...]
```

`Encode()` produces this byte slice. `DecodeBloomFilter()` is the exact inverse. No length prefix needed — the SSTable footer records the exact byte range.

### Integration in SSTableWriter

The writer accumulates all keys during `Add()`:

```go
// defensive copy — key is caller-owned, caller may reuse the slice
w.keys = append(w.keys, append([]byte{}, key...))
```

In `Finish()`, *after* writing all data records and the offset index, the bloom is built and written:

```go
bloomOffset, _ := w.fp.Seek(0, io.SeekCurrent)  // capture current position

bf := NewBloomFilter(max(int(w.count), 1), defaultBloomFPRate)
for _, key := range w.keys { bf.Add(key) }
bloomData := bf.Encode()
w.fp.Write(bloomData)
```

The bloom is built at finish time, not incrementally — `NewBloomFilter` needs the total key count upfront to size the bit array correctly.

### Integration in OpenSSTable

Footer fields added (extending 16 → 32 bytes):

```
[record_count:8][index_offset:8][bloom_offset:8][bloom_size:8]
```

On open, after loading the offset index:

```go
if bloomSize > 0 {
    bloomData := make([]byte, bloomSize)
    fp.ReadAt(bloomData, int64(bloomOffset))  // ReadAt: known offset, no cursor movement
    bloom = DecodeBloomFilter(bloomData)
}
```

`ReadAt` (not `Seek+Read`) because the bloom is a single chunk at a known position — it doesn't disturb the file cursor.

### Integration in Get — the payoff

```go
func (r *SSTableReader) Get(key []byte) ([]byte, bool, bool, error) {
    if r.bloom != nil && !r.bloom.MayContain(key) {
        return nil, false, false, nil   // zero disk I/O — definitely not here
    }
    // binary search only runs on bloom pass-through...
}
```

For a random key absent from most SSTables: the bloom check is pure computation (no syscalls). Binary search only runs on SSTables that pass the bloom. With 1% FP rate and 20 SSTables, on average 0.2 extra SSTables get a false binary search — negligible.

### Complete file layout

```
┌──────────────────────────────┐  ← offset 0
│  Record 0: [klen:4][vlen:4]  │
│            [tombstone:1]     │
│            key bytes         │
│            value bytes       │
├──────────────────────────────┤
│  Record 1, 2, ...            │
├──────────────────────────────┤  ← indexOffset
│  Offset index:               │
│  [offset of record 0 : 8]    │
│  [offset of record 1 : 8]    │
│  ...                         │
├──────────────────────────────┤  ← bloomOffset
│  Bloom filter:               │
│  [numBits:4][numHashes:4]    │
│  [bit_array...]              │
├──────────────────────────────┤  ← file_size - 32
│  Footer (32 bytes):          │
│  [record_count : 8]          │
│  [index_offset : 8]          │
│  [bloom_offset : 8]          │
│  [bloom_size   : 8]          │
└──────────────────────────────┘
```

The reader seeks to `file_size - 32` first. The footer is the anchor; all other sections are located by their absolute offsets stored there.
