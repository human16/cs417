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
	"encoding/binary"
	"encoding/gob"
	"flag"
	"fmt"
	"io"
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

type walRecord struct { // Write-Ahead Log that records changes to the disk before applied.
	Gen   uint64
	Index int
	Entry LogEntry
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

const compactEvery = 200 // compact when this many applied entries sit above the snapshot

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
	walGen      uint64     // incremented on each full state rewrite so stale WAL records are ignored
	walFile     *os.File   // append-only write-ahead log for fast log appends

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

	// Event-driven notifications and lifecycle
	applyCond *sync.Cond
	peerCh    []chan struct{}
	stopCh    chan struct{}
	stopOnce  sync.Once

	// Persistent RPC connections to peers (independent of kv.mu)
	peerMu      []sync.Mutex
	peerClients []*rpc.Client
}

func (kv *KVServer) lastIndex() int { return kv.snapshotIndex + len(kv.log) - 1 }

func (kv *KVServer) termAt(i int) int { return kv.log[i-kv.snapshotIndex].Term }

func (kv *KVServer) entry(i int) LogEntry { return kv.log[i-kv.snapshotIndex] }

func (kv *KVServer) notifyPeers() {
	for i := range kv.peerCh {
		if i == kv.me {
			continue
		}
		select {
		case kv.peerCh[i] <- struct{}{}:
		default:
		}
	}
}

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

	kv.walGen++
	var buf bytes.Buffer
	e := gob.NewEncoder(&buf)
	e.Encode(kv.currentTerm)
	e.Encode(kv.votedFor)
	e.Encode(kv.snapshotIndex)
	e.Encode(kv.walGen)
	e.Encode(kv.log)
	kv.writeAtomic("state", buf.Bytes())

	if kv.walFile != nil {
		kv.walFile.Truncate(0)
		kv.walFile.Seek(0, io.SeekStart)
	}
}

func (kv *KVServer) persistAppend(startIdx int, entries []LogEntry) {
	if kv.isDead() || len(entries) == 0 {
		return
	}
	if kv.walFile == nil {
		kv.persist()
		return
	}

	var out bytes.Buffer
	var lenBuf [4]byte
	for i, e := range entries {
		var recBuf bytes.Buffer
		rec := walRecord{Gen: kv.walGen, Index: startIdx + i, Entry: e}
		if err := gob.NewEncoder(&recBuf).Encode(rec); err != nil {
			panic(err)
		}
		binary.LittleEndian.PutUint32(lenBuf[:], uint32(recBuf.Len()))
		out.Write(lenBuf[:])
		out.Write(recBuf.Bytes())
	}

	if _, err := kv.walFile.Write(out.Bytes()); err != nil {
		if !kv.isDead() {
			panic(err)
		}
		return
	}
	if err := kv.walFile.Sync(); err != nil && !kv.isDead() {
		panic(err)
	}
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
	kv.applyCond.Broadcast()
	kv.persist()
	return nil
}

func (kv *KVServer) getPeerClient(peer int) (*rpc.Client, bool) {
	kv.peerMu[peer].Lock()
	defer kv.peerMu[peer].Unlock()

	if kv.isDead() {
		return nil, false
	}
	if kv.peerClients[peer] != nil {
		return kv.peerClients[peer], true
	}

	conn, err := net.DialTimeout("tcp", kv.peers[peer], 100*time.Millisecond)
	if err != nil {
		return nil, false
	}
	c := rpc.NewClient(conn)
	kv.peerClients[peer] = c
	return c, false
}

func (kv *KVServer) dropPeerClient(peer int, c *rpc.Client) {
	kv.peerMu[peer].Lock()
	if kv.peerClients[peer] == c {
		kv.peerClients[peer] = nil
		c.Close()
	}
	kv.peerMu[peer].Unlock()
}

func (kv *KVServer) call(peer int, method string, args, reply interface{}, timeout time.Duration) bool {
	for attempt := 0; attempt < 2; attempt++ {
		c, fromCache := kv.getPeerClient(peer)
		if c == nil {
			return false
		}

		done := c.Go("KVServer."+method, args, reply, make(chan *rpc.Call, 1)).Done

		timer := time.NewTimer(timeout)
		select {
		case call := <-done:
			timer.Stop()
			if call.Error == nil {
				return true
			}
			kv.dropPeerClient(peer, c)
			if !fromCache {
				return false
			}
			// Cached connection was stale (e.g. peer restarted); retry once with a fresh dial.
		case <-timer.C:
			kv.dropPeerClient(peer, c)
			return false
		}
	}
	return false
}

func (kv *KVServer) stepDown(term int) {
	kv.currentTerm = term
	kv.votedFor = -1
	kv.role = Follower
	kv.failWaiters(-1)
	kv.applyCond.Broadcast()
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

	truncated := false
	appendStart := 0
	var appended []LogEntry

	for i, e := range entries {
		idx := prev + 1 + i
		if idx <= kv.lastIndex() {
			if kv.termAt(idx) == e.Term {
				continue
			}
			kv.log = kv.log[:idx-kv.snapshotIndex]
			truncated = true
		}
		appendStart = idx
		appended = entries[i:]
		kv.log = append(kv.log, appended...)
		break
	}

	if truncated {
		kv.persist()
	} else if len(appended) > 0 {
		kv.persistAppend(appendStart, appended)
	}

	if a.LeaderCommit > kv.commitIndex {
		newCommit := min(a.LeaderCommit, prev+len(entries))
		if newCommit > kv.commitIndex {
			kv.commitIndex = newCommit
			kv.applyCond.Broadcast()
		}
	}

	rep.Success = true
	return nil
}

func (kv *KVServer) sendAppend(peer, term int) bool {
	kv.mu.Lock()

	if kv.role != Leader || kv.currentTerm != term {
		kv.mu.Unlock()
		return false
	}

	next := kv.nextLogIndex[peer]

	if next <= kv.snapshotIndex {
		sargs := InstallSnapshotArgs{
			Term:      term,
			LeaderId:  kv.me,
			LastIndex: kv.snapshotIndex,
			LastTerm:  kv.log[0].Term,
			Data:      kv.snapshotData,
		}

		kv.mu.Unlock()

		var srep InstallSnapshotReply

		if !kv.call(peer, "InstallSnapshot", &sargs, &srep, 2500*time.Millisecond) {
			return false
		}

		kv.mu.Lock()
		defer kv.mu.Unlock()
		if kv.role != Leader || kv.currentTerm != term {
			return false
		}

		if srep.Term > kv.currentTerm {
			kv.stepDown(srep.Term)
			return false
		}

		if sargs.LastIndex > kv.matchLogIndex[peer] {
			kv.matchLogIndex[peer] = sargs.LastIndex
		}

		if kv.nextLogIndex[peer] <= sargs.LastIndex {
			kv.nextLogIndex[peer] = sargs.LastIndex + 1
		}
		return kv.nextLogIndex[peer] <= kv.lastIndex()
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
		return false
	}

	kv.mu.Lock()
	defer kv.mu.Unlock()

	if kv.role != Leader || kv.currentTerm != term {
		return false
	}

	if reply.Term > kv.currentTerm {
		kv.stepDown(reply.Term)
		return false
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
				kv.applyCond.Broadcast()
				kv.notifyPeers()
				break
			}
		}

		return kv.nextLogIndex[peer] <= kv.lastIndex()
	}

	if kv.nextLogIndex[peer] == next {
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
		return true
	}
	return false
}

func (kv *KVServer) replicatePeer(peer, term int) {
	timer := time.NewTimer(50 * time.Millisecond)
	defer timer.Stop()

	for !kv.isDead() {
		kv.mu.Lock()
		stillLeader := kv.role == Leader && kv.currentTerm == term
		kv.mu.Unlock()
		if !stillLeader {
			return
		}

		if kv.sendAppend(peer, term) {
			continue
		}

		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(50 * time.Millisecond)

		select {
		case <-kv.peerCh[peer]:
		case <-timer.C:
		case <-kv.stopCh:
			return
		}
	}
}

func (kv *KVServer) confirmLeader(term int) bool {
	if len(kv.peers) == 1 {
		return true
	}

	kv.mu.Lock()
	if kv.role != Leader || kv.currentTerm != term {
		kv.mu.Unlock()
		return false
	}
	args := AppendEntriesArgs{
		Term:         term,
		LeaderId:     kv.me,
		PrevLogIndex: kv.lastIndex(),
		PrevLogTerm:  kv.log[len(kv.log)-1].Term,
		Entries:      nil,
		LeaderCommit: kv.commitIndex,
	}
	kv.mu.Unlock()

	resCh := make(chan bool, len(kv.peers)-1)
	for i := range kv.peers {
		if i == kv.me {
			continue
		}
		go func(peer int) {
			var reply AppendEntriesReply
			if !kv.call(peer, "AppendEntries", &args, &reply, 300*time.Millisecond) {
				resCh <- false
				return
			}
			if reply.Term > term {
				kv.mu.Lock()
				if reply.Term > kv.currentTerm {
					kv.stepDown(reply.Term)
				}
				kv.mu.Unlock()
				resCh <- false
				return
			}
			resCh <- true
		}(i)
	}

	acks := 1
	needed := len(kv.peers)/2 + 1
	remaining := len(kv.peers) - 1

	timer := time.NewTimer(500 * time.Millisecond)
	defer timer.Stop()

	for remaining > 0 {
		select {
		case ok := <-resCh:
			remaining--
			if ok {
				acks++
				if acks >= needed {
					return true
				}
			}
		case <-timer.C:
			return false
		case <-kv.stopCh:
			return false
		}
	}
	return false
}

func (kv *KVServer) becomeLeader() {
	kv.role = Leader
	kv.nextLogIndex = make([]int, len(kv.peers))
	kv.matchLogIndex = make([]int, len(kv.peers))
	for j := range kv.nextLogIndex {
		kv.nextLogIndex[j] = kv.lastIndex() + 1
	}
	term := kv.currentTerm
	for i := range kv.peers {
		if i != kv.me {
			go kv.replicatePeer(i, term)
		}
	}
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
		timer := time.NewTimer(timeout)
		select {
		case <-timer.C:
		case <-kv.stopCh:
			timer.Stop()
			return
		}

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
	kv.mu.Lock()
	defer kv.mu.Unlock()

	for !kv.isDead() {
		for !kv.isDead() && kv.lastApplied >= kv.commitIndex {
			kv.applyCond.Wait()
		}
		if kv.isDead() {
			return
		}

		for !kv.isDead() && kv.lastApplied < kv.commitIndex {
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
		}
		kv.applyCond.Broadcast()
	}
}

/*
MakeKVServer constructs this server. It must restore from dataDir if
there is saved state. Return promptly; put long running work in
goroutines spawned here.
*/
func MakeKVServer(peers []string, me int, dataDir string) *KVServer {
	kv := &KVServer{
		peers:       peers,
		me:          me,
		dataDir:     dataDir,
		dedup:       map[ClerkId]dedupEntry{},
		data:        map[string]string{},
		votedFor:    -1,
		log:         []LogEntry{{Term: 0}},
		role:        Follower,
		lastHeard:   time.Now(),
		waiters:     map[int]chan applyResult{},
		peerCh:      make([]chan struct{}, len(peers)),
		stopCh:      make(chan struct{}),
		peerMu:      make([]sync.Mutex, len(peers)),
		peerClients: make([]*rpc.Client, len(peers)),
	}
	kv.applyCond = sync.NewCond(&kv.mu)
	for i := range kv.peerCh {
		kv.peerCh[i] = make(chan struct{}, 1)
	}

	os.MkdirAll(dataDir, 0755)

	if b, err := os.ReadFile(dataDir + "/snapshot"); err == nil {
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

	if f, err := os.Open(dataDir + "/state"); err == nil {
		d := gob.NewDecoder(f)
		var term, voted, sidx int
		var wgen uint64
		var lg []LogEntry
		if d.Decode(&term) == nil && d.Decode(&voted) == nil && d.Decode(&sidx) == nil &&
			d.Decode(&wgen) == nil && d.Decode(&lg) == nil && len(lg) > 0 {
			kv.currentTerm, kv.votedFor, kv.walGen = term, voted, wgen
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

	walPath := dataDir + "/wal"
	if wf, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR, 0644); err == nil {
		var lenBuf [4]byte
		var validOffset int64
		for {
			if _, err := io.ReadFull(wf, lenBuf[:]); err != nil {
				break
			}
			n := int64(binary.LittleEndian.Uint32(lenBuf[:]))
			recBytes := make([]byte, n)
			if _, err := io.ReadFull(wf, recBytes); err != nil {
				break
			}
			var rec walRecord
			if err := gob.NewDecoder(bytes.NewReader(recBytes)).Decode(&rec); err != nil {
				break
			}
			validOffset += 4 + n
			if rec.Gen == kv.walGen && rec.Index == kv.lastIndex()+1 {
				kv.log = append(kv.log, rec.Entry)
			}
		}
		wf.Truncate(validOffset)
		wf.Seek(validOffset, io.SeekStart)
		kv.walFile = wf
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

	if args.Op == OpGet && kv.commitIndex > 0 && kv.termAt(kv.commitIndex) == kv.currentTerm {
		readIdx := kv.commitIndex
		term := kv.currentTerm
		kv.mu.Unlock()

		if !kv.confirmLeader(term) {
			if kv.isDead() {
				reply.Err = ErrShutdown
			} else {
				reply.Err = ErrWrongLeader
			}
			return nil
		}

		kv.mu.Lock()
		for !kv.isDead() && kv.lastApplied < readIdx && kv.role == Leader && kv.currentTerm == term {
			kv.applyCond.Wait()
		}
		if kv.isDead() {
			kv.mu.Unlock()
			reply.Err = ErrShutdown
			return nil
		}
		if kv.role != Leader || kv.currentTerm != term {
			kv.mu.Unlock()
			reply.Err = ErrWrongLeader
			return nil
		}
		v, ok := kv.data[args.Key]
		kv.mu.Unlock()
		reply.Value = v
		if ok {
			reply.Err = OK
		} else {
			reply.Err = ErrNoKey
		}
		return nil
	}

	if last, ok := kv.dedup[args.ClerkId]; ok && args.Seq <= last.Seq {
		reply.Value, reply.Err = last.Value, last.Err
		kv.mu.Unlock()
		return nil
	}

	entry := LogEntry{Term: kv.currentTerm, Op: args}
	kv.log = append(kv.log, entry)
	idx := kv.lastIndex()
	kv.persistAppend(idx, []LogEntry{entry})

	if len(kv.peers) == 1 {
		kv.commitIndex = idx
		kv.applyCond.Broadcast()
	} else {
		kv.notifyPeers()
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
	kv.stopOnce.Do(func() { close(kv.stopCh) })

	kv.mu.Lock()
	kv.failWaiters(-1)
	kv.applyCond.Broadcast()
	if kv.walFile != nil {
		kv.walFile.Close()
		kv.walFile = nil
	}
	kv.mu.Unlock()

	for i := range kv.peerMu {
		kv.peerMu[i].Lock()
		if kv.peerClients[i] != nil {
			kv.peerClients[i].Close()
			kv.peerClients[i] = nil
		}
		kv.peerMu[i].Unlock()
	}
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
	leader  int // This is the index of the leader server in servers

	connMu []sync.Mutex
	conns  []*rpc.Client
}

/*
MakeClerk returns a new Clerk. ClerkId must be unique across all
client processes that will ever share this cluster. A random 64 bit
value from crypto/rand is the usual answer. A per process counter
alone is not enough; see the P2 Piazza thread.
*/
func MakeClerk(servers []string) *Clerk {
	ck := &Clerk{
		servers: servers,
		connMu:  make([]sync.Mutex, len(servers)),
		conns:   make([]*rpc.Client, len(servers)),
	}
	max := new(big.Int).Lsh(big.NewInt(1), 64)

	n, err := crand.Int(crand.Reader, max)
	if err != nil {
		panic(err)
	}

	ck.id = ClerkId(n.Uint64())
	return ck
}

func (ck *Clerk) getClient(idx int) (*rpc.Client, bool) {
	ck.connMu[idx].Lock()
	defer ck.connMu[idx].Unlock()

	if ck.conns[idx] != nil {
		return ck.conns[idx], true
	}

	conn, err := net.DialTimeout("tcp", ck.servers[idx], 100*time.Millisecond)
	if err != nil {
		return nil, false
	}
	c := rpc.NewClient(conn)
	ck.conns[idx] = c
	return c, false
}

func (ck *Clerk) dropClient(idx int, c *rpc.Client) {
	ck.connMu[idx].Lock()
	if ck.conns[idx] == c {
		ck.conns[idx] = nil
		c.Close()
	}
	ck.connMu[idx].Unlock()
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
