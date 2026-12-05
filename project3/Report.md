Ben Yavin (by240) and Brandon Huang (bh626)

We chose the Raft protocol because of how understandable it was compared to the other consensus protocols, which made it
easier and more efficient for us to implement it.

Raft Paper Citation: Ongaro, Diego, and John Ousterhout. In Search of an Understandable Consensus Algorithm (Extended Version). Stanford University, 20 May 2014, raft.github.io/raft.pdf.

The invariants our protocol maintains are listed below:
- There is at most one leader per term. A server votes for at most one candidate per term, and currentTerm and votedFor are saved on the disk before the vote reply is sent. 
- A leader never overwrites or deletes its own log entries. Followers only truncate the log when there is a term conflict. 
- Logs are matched, meaning if two logs have an entry with the same index and term, the logs are identical up to that point.
- RequestVote grants a vote only if the candidate's log is at least as up to date (latest term, latest index)
- A leader advances commitIndex only for entries from its own current term that are on a majority.
- The applier applies entries strictly in index order, once each, only up to commitIndex.
- At-most-once where dedup[ClerkId] stores the latest (Seq, Value, Err) entries; a retried request returns the original reply and is never applied twice.

Walk-through of a Put:
1. The clerk sends a Put ClientRequest to the server it sees as the leader. If it reaches out to a non-leader, the non-leader replies ErrWrongLeader, and the clerk moves on to the next server.
2. The leader checks dedup. If this (ClerkId, Seq) was already applied, it replies with the saved result.
3. If the entry was not applied, the leader appends LogEntry{Term, Op} to its log, saves (persists) the log to disk, and registers a waiter channel based on the entry's log index.
4. The heartbeat loop calls sendAppend for each peer. It sends the all entries starting from nextLogIndex[peer]. If the peer is behind the snapshot, the leader sends InstallSnapshot instead.
5. Each follower checks and matches the entries, truncates any conflicting entries, appends, persists, and replies success.
6. When a majority holds the entry, and it is from the current term, the leader advances commitIndex.
7. The applier goroutine applies the entry to the map, records the result in dedup, and sends it on the waiter channel. Every 50 applied entries also triggers log compaction with the snapshots.
8. ClientRequest wakes up, checks that the result matches its (ClerkId, Seq), and replies OK. If nothing arrives in 2 seconds, it replies ErrTimeout, and the clerk retries with the same Seq.

Crash safety of the on-disk format in the middle of a write:
There are two files for data: the state and snapshot. Both are written with the same routine: write to <name>.tmp, fsync, then rename over the real file. Since rename is atomic, a crash mid-write results in only the complete old file or the complete new file. A leftover .tmp file is ignored on startup. persist() is called before any RPC reply and before the leader starts replicating a new entry. The order is snapshot first, then the trimmed state. If the crash happens in between, startup finds a snapshot newer than the log's snapshotIndex. commitIndex and lastApplied start at snapshotIndex, and the rest of the state is rebuilt by reviewing past log entries once a leader's heartbeat advances commitIndex.

Sketch of What Happens During Each Important Failure Scenarios:
Leader crashes mid-operation: The followers stop hearing heartbeats, then one times out and triggers an election. It wins an election with a higher term or loses and the process repeats. If the crashed leader's entry reached a majority, the new leader holds it and commits it. If not, the entry is lost. In both cases, the clerk times out or gets ErrWrongLeader and retries with the same Seq. The dedup ensures the operation is at-most-once, so a retry of a completed operation returns the saved reply.
Leader cut off into a minority: The majority nodes elects a new leader and keeps serving. During the partition, the old leader can try to append client entries, but it never reach a majority, so it never commits or applies them. When the partition heals, the old leader sees a higher term, steps down, and the new leader fixes its log entries.
Follower offline, then rejoins: The follower restarts from its on-disk state. The leader's nextLogIndex backs up until the logs match, then fills in the missing entries. If those entries were compacted, the leader sends InstallSnapshot, and the follower installs the snapshot instead. A follower that rejoins with an empty disk goes through the same process.
All servers restart at once: Each loads its snapshot and log from disk, and an election follows after the first timeout. Committed entries are on a majority of disks, so they survive. The applied state is rebuilt by reviewing the log or snapshot once a leader commits something in its new term. Clients will block or keep retrying until a majority is back.


Compared to P2, performance took a significant hit going down from a high score of 19605 SGD steps per second to only 511.2 in P3.
This significance drop in performance comes from P2 running entirely on memory, and P3 having to switch to disk writes and more logic that has to be followed because of the additional election logic that was added for this project that now takes longer to establish a consensus.

The performance results are:
=== RUN   TestPerf
    perf_test.go:53: P3 perf scenario: 3 server cluster, 10 dim SGD, 10s budget
    perf_test.go:113: PERF  sgd_steps_per_sec=511.2  commits_per_sec=0.0
--- PASS: TestPerf (11.01s)
PASS
ok  	cs417/p3	11.020s



The failure cases mentioned in the writeup handled in our code are the following:
A thousand concurrent writes from eight clerks are applied without loss or duplication, and the final state is identical on every live replica.
A retried Put after a lost reply does not apply twice.
A retried Append across a leader crash returns the same prior value it would have returned on the first attempt. 
Killing the leader mid-run
Partitioning the leader off
Restart a dead replica with the same on-disk state
Restart a dead replica with an empty disk
Run a long workload with log compaction

I used Claude AI to assist me with the syntax of implementing certain Raft invariants and protocols in Go and the splitCSV method. Prompts I used are as follows:
- How to split strings and trim whitespace in Go?
- How do I implement terms, logs, commit indexes, and last applied or last heard times in KVServer structs for Go?
- How exactly does waiters work for a client request?
- How to implement persistence and saving onto the disk in Go?
- How to implement additional Raft protocols like RequestVote, heartbeats, election timers, and appending to logs with structs and helper methods step by step? 
- How do I implement log compaction with snapshots based on my current log replication?
- kill the leader, partition the leader off, restart a dead replica with the same on-disk state, restart a dead replica with an empty disk, run a long workload with log compaction: How do I implement Go tests for these cases?
- [Pasted text in "What the code must do (65 points)"]: How do I implement Go test for these cases?