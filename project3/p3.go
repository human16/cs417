/*
p3.go

This is the only file you edit (plus yours_test.go for your own
tests). Add any helper types, fields, server to server RPC structs,
or package level variables you need. Do not change the signatures of
exported functions.

The skeleton below fixes only the client facing API and the
lifecycle (MakeKVServer, MakeClerk, Kill). The replication protocol
is your design.
*/

package main

import (
	"bytes"
	crand "crypto/rand"
	"encoding/gob"
	"flag"
	"fmt"
	"math/big"
	"math/rand"
	"net"
	"net/rpc"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

/*
KVServer is one server in the cluster. peers is the full list of
server RPC addresses including this one, and me is this server's
index into peers. dataDir is a directory on local disk you own; use
it for any persistent state your design needs (log, hard state,
snapshots, whatever).

A crashed server is "restarted" by throwing this object away and
constructing a new one with the same dataDir and the same peers
list.
*/

type dedupEntry struct {
	Seq   Seq
	Value string // Get result, or prior value for Append
	Err   Err
}

type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

type LogEntry struct {
	Term int
	Op   ClientArgs
}

type RequestVoteArgs struct {
	Term         int
	CandidateId  int
	LastLogIndex int
	LastLogTerm  int
}

type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

const compactEvery = 50 // compact when this many applied entries sit above the snapshot

type Snapshot struct {
	Index int
	Term  int
	Data  map[string]string
	Dedup map[ClerkId]dedupEntry
}

type InstallSnapshotArgs struct {
	Term      int
	LeaderId  int
	LastIndex int
	LastTerm  int
	Data      []byte
}

type InstallSnapshotReply struct {
	Term int
}

type AppendEntriesArgs struct {
	Term         int
	LeaderId     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term    int
	Success bool
	XTerm   int // -1 if follower's log is too short
	XIndex  int
	XLen    int
}

type applyResult struct {
	ClerkId ClerkId
	Seq     Seq
	Value   string
	Err     Err
}

type KVServer struct {
	mu      sync.Mutex
	peers   []string
	me      int
	dataDir string
	dead    int32

	data  map[string]string
	dedup map[ClerkId]dedupEntry // latest (Seq, result) per clerk, for at-most-once

	// Persistent: saved to dataDir
	currentTerm int
	votedFor    int        // candidate voted for this term, -1 = none
	log         []LogEntry // log[0] is a dummy entry, real entries start at 1

	// Volatile
	role        Role      // Follower, Candidate, or Leader
	commitIndex int       // highest log index known to be on a majority
	lastApplied int       // highest index actually executed (applied) against data and dedup
	lastHeard   time.Time // last time heard from a valid leader or granted a vote

	// Leader only (reset on each election win)
	nextLogIndex  []int // next log index leader thinks needs to be sent to peer i
	matchLogIndex []int // highest log index known to be replicated on peer i

	waiters map[int]chan applyResult // Lets ClientRequest wait for its log index to be applied

	snapshotIndex int    // log index covered by the snapshot; log[0] stands in for it
	snapshotData  []byte // encoded latest snapshot, sent to lagging followers

	/* Add your state here: the map, the dedup table, your log or
	   any other ordering structure, timers, goroutines. */
}

func (kv *KVServer) lastIndex() int { return kv.snapshotIndex + len(kv.log) - 1 }

func (kv *KVServer) termAt(i int) int { return kv.log[i-kv.snapshotIndex].Term }

func (kv *KVServer) entry(i int) LogEntry { return kv.log[i-kv.snapshotIndex] }

// wakes and removes pending ClientRequest waiters
func (kv *KVServer) failWaiters(upTo int) {
	for idx, ch := range kv.waiters {
		if upTo == -1 || idx <= upTo {
			select {
			case ch <- applyResult{}:
			default:
			}
			delete(kv.waiters, idx)
		}
	}
}

func (kv *KVServer) writeAtomic(name string, b []byte) {
	if kv.isDead() {
		return
	}

	tmp := kv.dataDir + "/" + name + ".tmp"
	f, err := os.Create(tmp)

	if err == nil {
		_, err = f.Write(b)

		if err == nil {
			err = f.Sync()
		}

		f.Close()
	}

	if err == nil {
		err = os.Rename(tmp, kv.dataDir+"/"+name)
	}

	if err != nil && !kv.isDead() {
		panic(err)
	}
}

// save variables to the disk
func (kv *KVServer) persist() {
	if kv.isDead() {
		return
	}

	var buf bytes.Buffer
	e := gob.NewEncoder(&buf)
	e.Encode(kv.currentTerm)
	e.Encode(kv.votedFor)
	e.Encode(kv.snapshotIndex)
	e.Encode(kv.log)
	kv.writeAtomic("state", buf.Bytes())
}

func (kv *KVServer) compact(upto int) {
	if upto <= kv.snapshotIndex || upto > kv.lastApplied {
		return
	}

	snap := Snapshot{Index: upto, Term: kv.termAt(upto), Data: kv.data, Dedup: kv.dedup}
	var buf bytes.Buffer

	if err := gob.NewEncoder(&buf).Encode(snap); err != nil {
		panic(err)
	}

	kv.writeAtomic("snapshot", buf.Bytes()) // snapshot first, then the trimmed log
	kv.snapshotData = buf.Bytes()

	newLog := []LogEntry{{Term: snap.Term}}
	newLog = append(newLog, kv.log[upto-kv.snapshotIndex+1:]...)
	kv.log = newLog
	kv.snapshotIndex = upto
	kv.persist()
}

func (kv *KVServer) InstallSnapshot(a *InstallSnapshotArgs, rep *InstallSnapshotReply) error {
	if kv.isDead() {
		return rpc.ErrShutdown
	}

	kv.mu.Lock()
	defer kv.mu.Unlock()

	if a.Term > kv.currentTerm {
		kv.stepDown(a.Term)
	}

	rep.Term = kv.currentTerm

	if a.Term < kv.currentTerm {
		return nil
	}

	kv.role = Follower
	kv.lastHeard = time.Now()

	if a.LastIndex <= kv.snapshotIndex || a.LastIndex <= kv.commitIndex {
		return nil
	}

	var s Snapshot

	if gob.NewDecoder(bytes.NewReader(a.Data)).Decode(&s) != nil {
		return nil
	}

	if s.Data == nil {
		s.Data = map[string]string{}
	}

	if s.Dedup == nil {
		s.Dedup = map[ClerkId]dedupEntry{}
	}

	newLog := []LogEntry{{Term: a.LastTerm}}

	if a.LastIndex <= kv.lastIndex() && kv.termAt(a.LastIndex) == a.LastTerm {
		newLog = append(newLog, kv.log[a.LastIndex-kv.snapshotIndex+1:]...)
	}

	kv.writeAtomic("snapshot", a.Data)
	kv.log = newLog
	kv.snapshotIndex = a.LastIndex
	kv.snapshotData = a.Data
	kv.data, kv.dedup = s.Data, s.Dedup
	kv.commitIndex = a.LastIndex
	kv.lastApplied = a.LastIndex
	kv.failWaiters(a.LastIndex)
	kv.persist()
	return nil
}

func (kv *KVServer) call(peer int, method string, args, reply interface{}, timeout time.Duration) bool {
	conn, err := net.DialTimeout("tcp", kv.peers[peer], 100*time.Millisecond)
	if err != nil {
		return false
	}

	c := rpc.NewClient(conn)
	defer c.Close()

	done := c.Go("KVServer."+method, args, reply, make(chan *rpc.Call, 1)).Done

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case call := <-done:
		return call.Error == nil
	case <-timer.C:
		return false
	}
}

func (kv *KVServer) stepDown(term int) {
	kv.currentTerm = term
	kv.votedFor = -1
	kv.role = Follower
	kv.failWaiters(-1)
	kv.persist()
}

func (kv *KVServer) RequestVote(a *RequestVoteArgs, rep *RequestVoteReply) error {
	if kv.isDead() {
		return rpc.ErrShutdown
	}

	kv.mu.Lock()
	defer kv.mu.Unlock()

	if a.Term > kv.currentTerm {
		kv.stepDown(a.Term)
	}

	rep.Term = kv.currentTerm
	rep.VoteGranted = false

	if a.Term < kv.currentTerm {
		return nil
	}

	lastIdx := kv.lastIndex()
	lastTerm := kv.log[len(kv.log)-1].Term // based on compacted log length instead of lastIndex adjusted by snapshot offset
	upToDate := a.LastLogTerm > lastTerm || (a.LastLogTerm == lastTerm && a.LastLogIndex >= lastIdx)

	if (kv.votedFor == -1 || kv.votedFor == a.CandidateId) && upToDate {
		kv.votedFor = a.CandidateId
		kv.persist()
		kv.lastHeard = time.Now()
		rep.VoteGranted = true
	}

	return nil
}

func (kv *KVServer) AppendEntries(a *AppendEntriesArgs, rep *AppendEntriesReply) error {
	if kv.isDead() {
		return rpc.ErrShutdown
	}

	kv.mu.Lock()
	defer kv.mu.Unlock()

	rep.Success = false

	if a.Term > kv.currentTerm {
		kv.stepDown(a.Term)
	}

	rep.Term = kv.currentTerm

	if a.Term < kv.currentTerm {
		return nil
	}

	kv.role = Follower
	kv.lastHeard = time.Now()

	prev := a.PrevLogIndex
	entries := a.Entries

	if prev < kv.snapshotIndex {
		skip := kv.snapshotIndex - prev

		if skip >= len(entries) {
			entries = nil
		} else {
			entries = entries[skip:]
		}

		prev = kv.snapshotIndex
	}

	if prev > kv.lastIndex() {
		rep.XTerm = -1
		rep.XLen = kv.lastIndex() + 1
		return nil
	}

	if prev == a.PrevLogIndex && kv.termAt(prev) != a.PrevLogTerm {
		rep.XTerm = kv.termAt(prev)
		idx := prev
		for idx > kv.snapshotIndex && kv.termAt(idx-1) == rep.XTerm {
			idx--
		}
		rep.XIndex = idx
		rep.XLen = kv.lastIndex() + 1
		return nil
	}

	changed := false

	for i, e := range entries {
		idx := prev + 1 + i
		if idx <= kv.lastIndex() {
			if kv.termAt(idx) == e.Term {
				continue
			}

			kv.log = kv.log[:idx-kv.snapshotIndex]
		}
		kv.log = append(kv.log, entries[i:]...)
		changed = true
		break
	}

	if changed {
		kv.persist()
	}

	if a.LeaderCommit > kv.commitIndex {
		newCommit := min(a.LeaderCommit, prev+len(entries))
		if newCommit > kv.commitIndex {
			kv.commitIndex = newCommit
		}
	}

	rep.Success = true
	return nil
}

func (kv *KVServer) sendAppend(peer, term int) {
	kv.mu.Lock()

	if kv.role != Leader || kv.currentTerm != term {
		kv.mu.Unlock()
		return
	}

	next := kv.nextLogIndex[peer]

	if next <= kv.snapshotIndex {
		sargs := InstallSnapshotArgs{ // if a peer is behind and entries are compacted, use InstallSnapshot
			Term:      term,
			LeaderId:  kv.me,
			LastIndex: kv.snapshotIndex,
			LastTerm:  kv.log[0].Term,
			Data:      kv.snapshotData,
		}

		kv.mu.Unlock()

		var srep InstallSnapshotReply

		if !kv.call(peer, "InstallSnapshot", &sargs, &srep, 2500*time.Millisecond) {
			return
		}

		kv.mu.Lock()
		defer kv.mu.Unlock()
		if kv.role != Leader || kv.currentTerm != term {
			return
		}

		if srep.Term > kv.currentTerm {
			kv.stepDown(srep.Term)
			return
		}

		if sargs.LastIndex > kv.matchLogIndex[peer] {
			kv.matchLogIndex[peer] = sargs.LastIndex
		}

		if kv.nextLogIndex[peer] <= sargs.LastIndex {
			kv.nextLogIndex[peer] = sargs.LastIndex + 1
		}
		return
	}

	args := AppendEntriesArgs{
		Term:         term,
		LeaderId:     kv.me,
		PrevLogIndex: next - 1,
		PrevLogTerm:  kv.termAt(next - 1),
		Entries:      append([]LogEntry(nil), kv.log[next-kv.snapshotIndex:]...),
		LeaderCommit: kv.commitIndex,
	}

	kv.mu.Unlock()

	var reply AppendEntriesReply

	if !kv.call(peer, "AppendEntries", &args, &reply, 300*time.Millisecond) {
		return
	}

	kv.mu.Lock()
	defer kv.mu.Unlock()

	if kv.role != Leader || kv.currentTerm != term {
		return
	}

	if reply.Term > kv.currentTerm {
		kv.stepDown(reply.Term)
		return
	}

	if reply.Success {
		m := args.PrevLogIndex + len(args.Entries)

		if m > kv.matchLogIndex[peer] {
			kv.matchLogIndex[peer] = m
			kv.nextLogIndex[peer] = m + 1
		}

		for n := kv.lastIndex(); n > kv.commitIndex; n-- {
			if kv.termAt(n) != kv.currentTerm {
				break
			}

			count := 1

			for i := range kv.peers {
				if i != kv.me && kv.matchLogIndex[i] >= n {
					count++
				}
			}

			if count > len(kv.peers)/2 {
				kv.commitIndex = n
				break
			}
		}

	} else if kv.nextLogIndex[peer] == next {
		if reply.XTerm == -1 {
			kv.nextLogIndex[peer] = reply.XLen
		} else {
			found := -1
			start := min(next-1, kv.lastIndex())
			for k := start; k > kv.snapshotIndex; k-- {
				if kv.termAt(k) == reply.XTerm {
					found = k
					break
				}
			}
			if found != -1 {
				kv.nextLogIndex[peer] = found + 1
			} else {
				kv.nextLogIndex[peer] = reply.XIndex
			}
		}
		if kv.nextLogIndex[peer] < 1 {
			kv.nextLogIndex[peer] = 1
		}
	}
}

func (kv *KVServer) heartbeatLoop(term int) {
	for !kv.isDead() {
		kv.mu.Lock()
		if kv.role != Leader || kv.currentTerm != term {
			kv.mu.Unlock()
			return
		}

		for i := range kv.peers {
			if i != kv.me {
				go kv.sendAppend(i, term)
			}
		}

		kv.mu.Unlock()
		time.Sleep(50 * time.Millisecond)
	}
}

func (kv *KVServer) becomeLeader() {
	kv.role = Leader
	kv.nextLogIndex = make([]int, len(kv.peers))
	kv.matchLogIndex = make([]int, len(kv.peers))
	for j := range kv.nextLogIndex {
		kv.nextLogIndex[j] = kv.lastIndex() + 1
	}
	go kv.heartbeatLoop(kv.currentTerm)
}

func (kv *KVServer) startElection() {
	kv.role = Candidate
	kv.currentTerm++
	kv.votedFor = kv.me
	kv.lastHeard = time.Now()
	kv.persist()

	votes := 1
	if votes > len(kv.peers)/2 {
		kv.becomeLeader()
		return
	}

	term := kv.currentTerm
	args := RequestVoteArgs{
		Term:         term,
		CandidateId:  kv.me,
		LastLogIndex: kv.lastIndex(),
		LastLogTerm:  kv.log[len(kv.log)-1].Term,
	}

	for i := range kv.peers {
		if i == kv.me {
			continue
		}
		go func(i int) {
			var reply RequestVoteReply
			if !kv.call(i, "RequestVote", &args, &reply, 300*time.Millisecond) {
				return // peer unreachable, no vote
			}
			kv.mu.Lock()
			defer kv.mu.Unlock()

			if kv.currentTerm != term || kv.role != Candidate {
				return
			}

			if reply.Term > kv.currentTerm {
				kv.stepDown(reply.Term)
				return
			}

			if reply.VoteGranted {
				votes++
				if votes > len(kv.peers)/2 {
					kv.becomeLeader()
				}
			}
		}(i)
	}
}

func (kv *KVServer) electionTicker() {
	for !kv.isDead() {
		timeout := time.Duration(150+rand.Intn(150)) * time.Millisecond
		time.Sleep(timeout)
		kv.mu.Lock()

		if !kv.isDead() && kv.role != Leader && time.Since(kv.lastHeard) >= timeout {
			kv.startElection()
		}

		kv.mu.Unlock()
	}
}

func (kv *KVServer) applyOp(op ClientArgs) applyResult {
	if last, ok := kv.dedup[op.ClerkId]; ok && op.Seq <= last.Seq {
		return applyResult{op.ClerkId, op.Seq, last.Value, last.Err}
	}
	var val string
	err := OK
	switch op.Op {
	case OpGet:
		v, ok := kv.data[op.Key]
		val = v
		if !ok {
			err = ErrNoKey
		}
	case OpPut:
		kv.data[op.Key] = op.Value
	case OpAppend:
		val = kv.data[op.Key] // prior value
		kv.data[op.Key] = val + op.Value
	}
	kv.dedup[op.ClerkId] = dedupEntry{Seq: op.Seq, Value: val, Err: err}
	return applyResult{op.ClerkId, op.Seq, val, err}
}

func (kv *KVServer) applier() {
	for !kv.isDead() {
		kv.mu.Lock()
		if kv.lastApplied < kv.commitIndex {
			kv.lastApplied++
			idx := kv.lastApplied
			res := kv.applyOp(kv.entry(idx).Op)
			if ch, ok := kv.waiters[idx]; ok {
				ch <- res
				delete(kv.waiters, idx)
			}
			if kv.lastApplied-kv.snapshotIndex >= compactEvery {
				kv.compact(kv.lastApplied)
			}
			kv.mu.Unlock()
		} else {
			kv.mu.Unlock()
			time.Sleep(10 * time.Millisecond)
		}
	}
}

/*
MakeKVServer constructs this server. It must restore from dataDir if
there is saved state. Return promptly; put long running work in
goroutines spawned here.
*/
func MakeKVServer(peers []string, me int, dataDir string) *KVServer {
	_, _, _ = peers, me, dataDir
	// panic("not implemented yet")

	kv := &KVServer{peers: peers, me: me, dataDir: dataDir}
	kv.dead = 0
	kv.dedup = map[ClerkId]dedupEntry{}
	kv.data = map[string]string{}
	kv.mu = sync.Mutex{}
	kv.votedFor = -1
	kv.currentTerm = 0
	kv.log = []LogEntry{{Term: 0}} // dummy entry at index 0
	kv.role = Follower
	kv.lastHeard = time.Now()
	kv.waiters = map[int]chan applyResult{}

	os.MkdirAll(dataDir, 0755) // owner can read, write, execute; group can read, execute; everyone else can read, execute

	if b, err := os.ReadFile(dataDir + "/snapshot"); err == nil { // load the snapshot for a server to handle crash recovery
		var s Snapshot
		if gob.NewDecoder(bytes.NewReader(b)).Decode(&s) == nil {
			if s.Data != nil {
				kv.data = s.Data
			}
			if s.Dedup != nil {
				kv.dedup = s.Dedup
			}
			kv.snapshotIndex = s.Index
			kv.snapshotData = b
			kv.log = []LogEntry{{Term: s.Term}}
			kv.commitIndex, kv.lastApplied = s.Index, s.Index
		}
	}

	if f, err := os.Open(dataDir + "/state"); err == nil { // load the state for a server to handle crash recovery
		d := gob.NewDecoder(f)
		var term, voted, sidx int
		var lg []LogEntry
		if d.Decode(&term) == nil && d.Decode(&voted) == nil && d.Decode(&sidx) == nil &&
			d.Decode(&lg) == nil && len(lg) > 0 {
			kv.currentTerm, kv.votedFor = term, voted
			switch {
			case sidx == kv.snapshotIndex:
				kv.log = lg
			case sidx < kv.snapshotIndex:
				// crashed between the snapshot write and the state write
				cut := kv.snapshotIndex - sidx
				if cut < len(lg) && lg[cut].Term == kv.log[0].Term {
					kv.log = append(kv.log, lg[cut+1:]...)
				}
			}
		}
		f.Close()
	}

	go kv.electionTicker()
	go kv.applier()

	return kv
}

/*
ClientRequest handles Get, Put, and Append. Your implementation
decides when to accept, when to reject with ErrWrongLeader, and how
to produce the reply. At most once semantics keyed on (ClerkId, Seq)
are required: a retried request with the same key returns the same
reply as the first time.
*/
func (kv *KVServer) ClientRequest(args ClientArgs, reply *ClientReply) error {
	// panic("not implemented yet")
	if kv.isDead() {
		reply.Err = ErrShutdown
		return nil
	}

	kv.mu.Lock()

	if kv.role != Leader {
		kv.mu.Unlock()
		reply.Err = ErrWrongLeader
		return nil
	}

	if last, ok := kv.dedup[args.ClerkId]; ok && args.Seq <= last.Seq {
		reply.Value, reply.Err = last.Value, last.Err
		kv.mu.Unlock()
		return nil
	}

	kv.log = append(kv.log, LogEntry{Term: kv.currentTerm, Op: args})
	kv.persist()
	idx := kv.lastIndex()
	if len(kv.peers) == 1 {
		kv.commitIndex = idx
	}
	ch := make(chan applyResult, 1)
	kv.waiters[idx] = ch
	kv.mu.Unlock()

	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()

	select {
	case res := <-ch:
		if kv.isDead() {
			reply.Err = ErrShutdown
			return nil
		}
		if res.ClerkId == args.ClerkId && res.Seq == args.Seq {
			reply.Value, reply.Err = res.Value, res.Err
			return nil
		}
		reply.Err = ErrWrongLeader
	case <-timer.C:
		reply.Err = ErrTimeout
	}

	kv.mu.Lock()
	if kv.waiters[idx] == ch {
		delete(kv.waiters, idx)
	}
	kv.mu.Unlock()
	return nil
}

/*
Kill marks this server dead. Goroutines should notice via
kv.isDead() and exit. RPC handlers should return ErrShutdown after
Kill.
*/
func (kv *KVServer) Kill() {
	atomic.StoreInt32(&kv.dead, 1)
	kv.mu.Lock()
	kv.failWaiters(-1)
	kv.mu.Unlock()
}

func (kv *KVServer) isDead() bool {
	return atomic.LoadInt32(&kv.dead) != 0
}

/*
Clerk is the client side helper. It hides which server is currently
leader, retries on timeouts, and guarantees at most once via
(ClerkId, Seq).

Given the full server list, a sensible Clerk remembers the last
known leader and tries it first before probing others.
*/
type Clerk struct {
	mu      sync.Mutex
	servers []string
	id      ClerkId
	seq     uint64
	leader  int // This is the index of the leader server in servers ^

	/* Add your state here. */
}

/*
MakeClerk returns a new Clerk. ClerkId must be unique across all
client processes that will ever share this cluster. A random 64 bit
value from crypto/rand is the usual answer. A per process counter
alone is not enough; see the P2 Piazza thread.
*/
func MakeClerk(servers []string) *Clerk {
	ck := &Clerk{servers: servers}
	max := new(big.Int).Lsh(big.NewInt(1), 64)

	n, err := crand.Int(crand.Reader, max)
	if err != nil {
		panic(err)
	}

	ck.id = ClerkId(n.Uint64())
	ck.mu = sync.Mutex{}
	ck.leader = 0
	return ck
}

/*
nextSeq returns a fresh per clerk sequence number. A retry reuses
the Seq of the original.
*/
func (ck *Clerk) nextSeq() Seq {
	return Seq(atomic.AddUint64(&ck.seq, 1))
}

/*
Get returns the current value for key, or "" if missing. Keeps
retrying through timeouts and leader changes. Must be linearizable
with respect to Puts and Appends.
*/
func (ck *Clerk) Get(key string) string {
	// panic("not implemented yet")
	args := ClientArgs{Op: OpGet, Key: key, Value: "", ClerkId: ck.id, Seq: ck.nextSeq()}
	reply := ClientReply{}

	for true {
		ck.mu.Lock()
		target := ck.leader
		ck.mu.Unlock()

		reply = ClientReply{}

		conn, err := net.DialTimeout("tcp", ck.servers[target], time.Millisecond*100)
		if err == nil {
			client := rpc.NewClient(conn)
			// defer client.Close()

			call := client.Go("KVServer.ClientRequest", args, &reply, make(chan *rpc.Call, 1))

			select {
			case <-call.Done:
				if call.Error == nil && (reply.Err == OK || reply.Err == ErrNoKey) {
					ck.mu.Lock()
					ck.leader = target
					ck.mu.Unlock()
					client.Close()
					return reply.Value
				}
			case <-time.After(2500 * time.Millisecond):

			}
			client.Close()

		}
		ck.mu.Lock()
		ck.leader = (target + 1) % len(ck.servers)
		ck.mu.Unlock()
	}
	return reply.Value
}

/* Put overwrites the value for key. */
func (ck *Clerk) Put(key, value string) {
	args := ClientArgs{Op: OpPut, Key: key, Value: value, ClerkId: ck.id, Seq: ck.nextSeq()}
	reply := ClientReply{}

	for true {
		ck.mu.Lock()
		target := ck.leader
		ck.mu.Unlock()

		reply = ClientReply{}

		conn, err := net.DialTimeout("tcp", ck.servers[target], time.Millisecond*100)
		if err == nil {
			client := rpc.NewClient(conn)
			// defer client.Close()

			call := client.Go("KVServer.ClientRequest", args, &reply, make(chan *rpc.Call, 1))

			select {
			case <-call.Done:
				if call.Error == nil && (reply.Err == OK || reply.Err == ErrNoKey) {
					ck.mu.Lock()
					ck.leader = target
					ck.mu.Unlock()
					client.Close()
					return
				}
			case <-time.After(2500 * time.Millisecond):

			}
			client.Close()

		}
		ck.mu.Lock()
		ck.leader = (target + 1) % len(ck.servers)
		ck.mu.Unlock()
	}
}

/*
Append concatenates value to the current value for key and returns
the prior value (the value before this append was applied). A
retried Append must return the same prior value the first attempt
returned.
*/
func (ck *Clerk) Append(key, value string) string {
	args := ClientArgs{Op: OpAppend, Key: key, Value: value, ClerkId: ck.id, Seq: ck.nextSeq()}
	reply := ClientReply{}

	for true {
		ck.mu.Lock()
		target := ck.leader
		ck.mu.Unlock()

		reply = ClientReply{}

		conn, err := net.DialTimeout("tcp", ck.servers[target], time.Millisecond*100)
		if err == nil {
			client := rpc.NewClient(conn)
			// defer client.Close()

			call := client.Go("KVServer.ClientRequest", args, &reply, make(chan *rpc.Call, 1))

			select {
			case <-call.Done:
				if call.Error == nil && (reply.Err == OK || reply.Err == ErrNoKey) {
					ck.mu.Lock()
					ck.leader = target
					ck.mu.Unlock()
					client.Close()
					return reply.Value
				}
			case <-time.After(2500 * time.Millisecond):

			}
			client.Close()

		}
		ck.mu.Lock()
		ck.leader = (target + 1) % len(ck.servers)
		ck.mu.Unlock()
	}
	return reply.Value
}

func main() {
	mode := flag.String("mode", "", "kvserver | clerk")
	addr := flag.String("addr", "", "kvserver: this server's RPC address, e.g. localhost:9001")
	me := flag.Int("me", -1, "kvserver: this server's index into -peers")
	peersCSV := flag.String("peers", "", "kvserver / clerk: comma-separated full peer list")
	dataDir := flag.String("data", "", "kvserver: directory for persistent state (created if missing)")
	op := flag.String("op", "", "clerk: get | put | append")
	key := flag.String("key", "", "clerk: key")
	val := flag.String("val", "", "clerk: value for put/append")
	flag.Parse()

	switch *mode {
	case "kvserver":
		if *addr == "" || *me < 0 || *peersCSV == "" || *dataDir == "" {
			die("kvserver mode needs -addr -me -peers -data")
		}
		kv := MakeKVServer(splitCSV(*peersCSV), *me, *dataDir)
		rpc.Register(kv)
		serveForever(*addr)
	case "clerk":
		if *peersCSV == "" || *op == "" || *key == "" {
			die("clerk mode needs -peers -op -key")
		}
		ck := MakeClerk(splitCSV(*peersCSV))
		switch *op {
		case "get":
			fmt.Println(ck.Get(*key))
		case "put":
			ck.Put(*key, *val)
		case "append":
			fmt.Println(ck.Append(*key, *val))
		default:
			die("unknown -op: " + *op)
		}
	default:
		die("set -mode to kvserver or clerk")
	}
}

func die(msg string) {
	fmt.Fprintln(os.Stderr, msg)
	os.Exit(2)
}

/* net.Listen on tcp addr, loop over rpc.Accept. */
func serveForever(addr string) {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		die("listen failed: " + err.Error())
	}

	rpc.Accept(listener)
}

/* Split a comma separated string, trim whitespace. */
func splitCSV(s string) []string {
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}

	return out
}
