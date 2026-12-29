# DucklingDB — 120 Deep-Dive Questions

## System Design & Architecture

1. Walk me through DucklingDB's layered architecture from SQL client to disk. Why are the layers ordered the way they are — could you swap any two?

2. DucklingDB's fundamental abstraction is "everything is a single, monolithic sorted map." What does that mean concretely, and why is it the right abstraction for a distributed database?

3. How does DucklingDB achieve ACID guarantees? Walk through each letter — Atomicity, Consistency, Isolation, Durability — with a concrete example of which component provides it.

4. What is the difference between linearizability and serializability? Which property does DucklingDB provide, and at what layer is it enforced?

5. Where does DucklingDB sit on the CAP theorem triangle? In a network partition, what does it sacrifice — availability or consistency? Walk through what happens to a client write during a partition.

6. Why use an LSM tree instead of a B-tree for the storage engine? What does DucklingDB gain and what does it give up? When would a B-tree be the better choice?

7. Why use MVCC instead of traditional lock-based concurrency control? What does MVCC trade away to achieve non-blocking reads?

8. Why use Raft instead of Paxos for consensus? What specific property of Raft makes it more practical to implement correctly?

9. Why does DucklingDB use a gossip protocol for cluster membership instead of a centralized coordinator like ZooKeeper? What does gossip gain and what does it sacrifice?

10. Trace a single `INSERT INTO users VALUES (1, 'alice')` from the moment it hits the SQL layer to the moment it is durable on disk. Name every layer it crosses and what each layer does to it.

11. Why must a write be proposed through Raft *before* it is applied to the MVCC layer? What goes wrong if you apply to MVCC first and then replicate?

12. Why are reads served only from the Raft leader and not from followers? What anomaly can a follower read produce even if the follower's log is up to date?

13. What is "split-brain" in a distributed system, and exactly how does Raft prevent it? What is the minimum cluster size that can tolerate one node failure, and why?

14. What is the clock uncertainty problem in a distributed database, and why can't you solve it by synchronizing all clocks with NTP?

15. DucklingDB encodes MVCC timestamps in *descending* byte order. What concrete bug would appear if you encoded them in ascending order and did nothing else?

16. The non-locking distributed commit in M5 skips the 2PC prepare phase — there is no `PREPARE` message, only a commit to the anchor range. What failure scenario does this create, and how does intent resolution recover from it?

17. What is write amplification in an LSM tree, and what causes it? How does compaction make write amplification worse, and why is that acceptable?

18. System metadata (range descriptors, transaction records, node liveness) is stored as ordinary MVCC keys in the same sorted map as user data. What is the architectural advantage of this design versus a separate metadata store?

19. DucklingDB inherits CockroachDB's BatchRequest/BatchResponse as the uniform write interface. Why is batching at this layer — between the SQL executor and the Raft replica — architecturally important?

20. If you had to explain the hardest correctness problem you solved building DucklingDB, what would it be and why?

## LSM Storage Engine

21. What is an LSM tree and why is it better than a B-tree for write-heavy workloads?
22. Walk through the write path in your LSM engine — from `Put()` to disk.
23. What is the MemTable and why is it backed by a skip list instead of a hash map?
24. What is the WAL and what happens if the process crashes before a MemTable is flushed?
25. What data does each WAL entry contain, and how do you detect corruption on replay?
26. When does a MemTable get flushed to disk, and what determines the 4 MiB threshold?
27. What is an SSTable, and what are the three sections inside your SSTable file format?
28. What is the purpose of the index block inside an SSTable?
29. What does the footer of an SSTable contain and why does it need to be at the end?
30. Why are records inside an SSTable stored in sorted key order?
31. What is a bloom filter, and why does your LSM engine embed one per SSTable?
32. Explain the math behind optimal bloom filter sizing — how do you pick the number of bits and hash functions?
33. What are false positives and false negatives in a bloom filter, and which one is dangerous?
34. What is compaction and why does it need to happen at all?
35. When does an L0 file get compacted into L1, and what controls the threshold?
36. Why do tombstones only get removed at the deepest level during compaction?
37. What is a MergeIterator and how does it merge two sorted levels without loading everything into memory?
38. How does your MetaStore dual-slot approach ensure crash safety during compaction?
39. What is the read path — how does a `Get()` call search across MemTable, L0, L1… in order?
40. Why do L0 files overlap each other while L1+ files don't?

## MVCC

41. What is MVCC and why does it allow reads and writes to proceed without blocking each other?
42. How is an MVCC key encoded in your engine — what is the binary format?
43. Why are timestamps encoded in descending byte order in the key?
44. What is the metadata entry and why is it separate from the versioned entries?
45. What is a write intent, and how does it differ from a committed value?
46. What error does a reader get when it encounters a write intent from another transaction?
47. What is `WriteTooOldError` and when is it triggered?
48. What is the uncertainty window and what causes the `UncertaintyError`?
49. How does `MVCCGet` find the right version for a given read timestamp?
50. How does `MVCCScan` discover all keys in a range if they're interleaved with versioned entries?
51. How does `MVCCResolveWriteIntent` behave on commit vs. abort?
52. What does `MVCCPushIntent` do and when is it used?
53. What are the GC rules for deciding which MVCC versions to delete?
54. Why can't you just delete all old versions immediately after a new write?
55. What is the coarse `mvccMu` lock in your MVCC layer, and what's the scalability tradeoff?

## HLC (Hybrid Logical Clock)

56. What problem does a Hybrid Logical Clock solve that a plain wall clock does not?
57. What is the `Now()` algorithm in your HLC — when does the logical counter reset to zero vs. increment?
58. What does `Update(remote)` do and when is it called?
59. Why does HLC use `max(local, remote, physical)` for the wall component?
60. What is `maxOffset` and how does it relate to the uncertainty window in MVCC reads?
61. What guarantees does HLC provide about causal ordering of events across nodes?
62. What is the difference between `WallTime` and `Logical` in a timestamp, and when does `Logical` matter?

## Transactions

63. What is the difference between Snapshot Isolation (SI) and Serializable Snapshot Isolation (SSI)?
64. What anomaly can SI allow that SSI prevents?
65. What is a `ReadTimestamp` vs. `WriteTimestamp` in your transaction record?
66. What does it mean for a transaction's `WriteTimestamp` to be "pushed" and why does it happen?
67. In SSI mode, what happens if the `WriteTimestamp` gets pushed past the `ReadTimestamp` at commit time?
68. What is the transaction priority and how is it used to break deadlocks?
69. What is `MaxTimestamp` on a transaction and what does it guard against?
70. How does the timestamp cache prevent the "retroactive write" anomaly?
71. What happens when a write encounters a key whose read timestamp is already cached?
72. What is `TxnRetryError` and when does it get returned to the client?
73. Walk through the full lifecycle of a transaction from `Begin()` to `Commit()`.
74. How does a reader resolve a write intent from an in-progress transaction?
75. Why are aborted transactions' intents on other keys cleaned up lazily rather than eagerly?
76. What is `refreshRecord` and why do you need to re-read the transaction record before commit?
77. What bounds `maxWriteIntentResolutions` to 8, and what problem would removing that limit cause?

## Raft Consensus

78. What problem does Raft solve in a distributed system?
79. What are the three roles a Raft node can be in, and what are the transitions between them?
80. What is a term in Raft and why must it be persisted to durable storage?
81. What is a quorum and how does your implementation calculate it?
82. Walk through a leader election from the moment a follower's election timer fires.
83. What is the "up-to-date" check during vote granting (Raft §5.4.1)?
84. What is the no-op entry that a new leader appends and why is it needed?
85. How does the leader know when a log entry is safe to commit?
86. Why can a leader only commit entries from its own term (Raft §5.4.2)?
87. What is `nextIndex` vs. `matchIndex`, and how are they used for log replication?
88. What is `RejectHint` in a `MsgAppResp` and how does it speed up log backtracking?
89. What is the `HardState` and why does it need to be written to disk before sending responses?
90. What is `SoftState` and why does it NOT need to be persisted?
91. What is the Ready/Advance pattern and why is Raft designed as a pure state machine?
92. What bug did you fix with Raft §5.2 — what was happening and what was the fix?
93. What is the difference between `unstableEntries()` and `nextEntries()` in your RaftLog?
94. Why does `stableTo()` need both the index and the term to prune the unstable log?
95. How are log entries stored in the LSM engine — what is the key format?

## Replica and KV Server

96. What is the Replica and what is its relationship to the RawNode?
97. Why does the Replica's ready loop run in a single goroutine?
98. What does `handleReady()` do step-by-step when the Raft state machine has work?
99. How are proposals tracked from submission to completion — what is the `pending` map?
100. Why is `leadID` stored as an `atomic.Uint64` rather than a regular field protected by a mutex?
101. What is the `BatchHandler` and what MVCC operations does it dispatch?
102. How does a `BatchRequest` travel from the SQL executor all the way to the MVCC layer?
103. What is the `BatchSender` in the executor and when is it nil vs. populated?

## Gossip Protocol

104. What is a gossip protocol and why is it useful for cluster membership?
105. How does each gossip round work — what does a node send to its peers?
106. What is the high-water mark in your InfoStore and how does it prevent re-applying old updates?
107. What is a `Delta` and how is it computed for a specific peer?
108. What is TTL per gossip item and what happens to expired infos?
109. How does your Node discover the Raft peer IDs — what is the `waitForPeerIDs` flow?
110. What gossip keys does DucklingDB use, and what does each one carry?

## Networking / RPC

111. Why does gRPC use HTTP/2 as the transport and what does that give you for free?
112. What is the RPC connection pool in your `context.go` and why does it exist?
113. What does the heartbeat service measure, and how is the clock offset estimated from RTT?
114. How are Raft messages serialized when sent between nodes — what conversion happens?
115. What is the `ExecSQL` RPC, when does it propose through Raft vs. execute locally?

## SQL Layer

116. How is a table row encoded as a KV entry — what is the key format and value format?
117. Why is the primary key encoded into the KV key rather than just the value?
118. Why does `tableKeyRange` return `/<table>/` to `/<table>0` as the scan bounds?
119. How does `execSelect` with a `WHERE pk = val` clause differ from a full table scan?
120. What happens when you run `CREATE TABLE` on a non-leader node in your current implementation?
