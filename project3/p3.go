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

	/* Add your state here: the map, the dedup table, your log or
	   any other ordering structure, timers, goroutines. */
}

// save three variables to the disk
func (kv *KVServer) persist() {
	f, err := os.Create(kv.dataDir + "/state")
	if err != nil {
		panic(err)
	}

	e := gob.NewEncoder(f)
	e.Encode(kv.currentTerm)
	e.Encode(kv.votedFor)
	e.Encode(kv.log)
	f.Sync() // force the data onto the disk
	f.Close()
}

func (kv *KVServer) call(peer int, method string, args, reply interface{}) bool {
	conn, err := net.DialTimeout("tcp", kv.peers[peer], 100*time.Millisecond)
	if err != nil {
		return false // peer is down or unreachable
	}
	c := rpc.NewClient(conn)
	defer c.Close()

	done := c.Go("KVServer."+method, args, reply, make(chan *rpc.Call, 1)).Done
	select {
	case call := <-done:
		return call.Error == nil
	case <-time.After(300 * time.Millisecond):
		return false // peer too slow, give up
	}
}

func (kv *KVServer) stepDown(term int) {
	kv.currentTerm = term
	kv.votedFor = -1
	kv.role = Follower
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

	lastIdx := len(kv.log) - 1
	lastTerm := kv.log[lastIdx].Term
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

	if a.PrevLogIndex >= len(kv.log) || kv.log[a.PrevLogIndex].Term != a.PrevLogTerm {
		return nil
	}

	changed := false
	for i, e := range a.Entries { // modifying entries in the log
		idx := a.PrevLogIndex + 1 + i
		if idx < len(kv.log) {
			if kv.log[idx].Term == e.Term {
				continue // entry with same term exists
			}
			kv.log = kv.log[:idx] // remove entries with a different term
		}
		kv.log = append(kv.log, a.Entries[i:]...) // append any additional entries
		changed = true
		break
	}
	if changed {
		kv.persist()
	}

	if a.LeaderCommit > kv.commitIndex {
		last := a.PrevLogIndex + len(a.Entries)
		kv.commitIndex = min(a.LeaderCommit, last)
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
	args := AppendEntriesArgs{
		Term:         term,
		LeaderId:     kv.me,
		PrevLogIndex: next - 1,
		PrevLogTerm:  kv.log[next-1].Term,
		Entries:      append([]LogEntry(nil), kv.log[next:]...),
		LeaderCommit: kv.commitIndex,
	}

	kv.mu.Unlock()

	var reply AppendEntriesReply
	if !kv.call(peer, "AppendEntries", &args, &reply) {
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

		for n := len(kv.log) - 1; n > kv.commitIndex; n-- {
			if kv.log[n].Term != kv.currentTerm {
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

	} else if kv.nextLogIndex[peer] > 1 && kv.nextLogIndex[peer] == next { // follower did not match, and checks back up index > 0
		kv.nextLogIndex[peer] = next - 1 // back up 1 and check next heartbeat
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

func (kv *KVServer) startElection() {
	kv.role = Candidate
	kv.currentTerm++
	kv.votedFor = kv.me
	kv.lastHeard = time.Now()
	kv.persist()

	term := kv.currentTerm
	args := RequestVoteArgs{
		Term:         term,
		CandidateId:  kv.me,
		LastLogIndex: len(kv.log) - 1,
		LastLogTerm:  kv.log[len(kv.log)-1].Term,
	}
	votes := 1

	for i := range kv.peers {
		if i == kv.me {
			continue
		}
		go func(i int) {
			var reply RequestVoteReply
			if !kv.call(i, "RequestVote", &args, &reply) {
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
					kv.role = Leader
					kv.nextLogIndex = make([]int, len(kv.peers))
					kv.matchLogIndex = make([]int, len(kv.peers))
					for j := range kv.nextLogIndex {
						kv.nextLogIndex[j] = len(kv.log)
					}
					go kv.heartbeatLoop(kv.currentTerm)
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

		if kv.role != Leader && time.Since(kv.lastHeard) >= timeout {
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
			res := kv.applyOp(kv.log[idx].Op)
			if ch, ok := kv.waiters[idx]; ok {
				ch <- res
				delete(kv.waiters, idx)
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

	if f, err := os.Open(dataDir + "/state"); err == nil {
		d := gob.NewDecoder(f)
		var term, voted int
		var lg []LogEntry

		if d.Decode(&term) == nil && d.Decode(&voted) == nil && d.Decode(&lg) == nil && len(lg) > 0 {
			kv.currentTerm, kv.votedFor, kv.log = term, voted, lg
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

	if last, ok := kv.dedup[args.ClerkId]; ok && args.Seq == last.Seq {
		reply.Value, reply.Err = last.Value, last.Err
		kv.mu.Unlock()
		return nil
	}

	kv.log = append(kv.log, LogEntry{Term: kv.currentTerm, Op: args})
	kv.persist()
	idx := len(kv.log) - 1
	ch := make(chan applyResult, 1)
	kv.waiters[idx] = ch
	kv.mu.Unlock()

	select {
	case res := <-ch:
		if res.ClerkId == args.ClerkId && res.Seq == args.Seq {
			reply.Value, reply.Err = res.Value, res.Err
			return nil
		}
		reply.Err = ErrWrongLeader
	case <-time.After(2 * time.Second):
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
	// panic("not implemented yet")

	listener, err := net.Listen("tcp", addr)
	if err != nil {
		die("listen failed: " + err.Error())
	}

	rpc.Accept(listener)
}

/* Split a comma separated string, trim whitespace. */
func splitCSV(s string) []string {
	// panic("not implemented yet")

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
