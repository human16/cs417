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
	"flag"
	"fmt"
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
	nextIndex  []int // guess of the next log index to send to peer i
	matchIndex []int // highest log index known to be replicated on peer i

	// Lets ClientRequest wait for its log index to be applied
	waiters map[int]chan applyResult //

	/* Add your state here: the map, the dedup table, your log or
	   any other ordering structure, timers, goroutines. */
}

/*
MakeKVServer constructs this server. It must restore from dataDir if
there is saved state. Return promptly; put long running work in
goroutines spawned here.
*/
func MakeKVServer(peers []string, me int, dataDir string) *KVServer {
	// _, _, _ = peers, me, dataDir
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

	// I think more needs to be done here like some goroutines not sure yet though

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
	panic("not implemented yet")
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
	panic("not implemented yet")
}

/* Put overwrites the value for key. */
func (ck *Clerk) Put(key, value string) {
	panic("not implemented yet")
}

/*
Append concatenates value to the current value for key and returns
the prior value (the value before this append was applied). A
retried Append must return the same prior value the first attempt
returned.
*/
func (ck *Clerk) Append(key, value string) string {
	panic("not implemented yet")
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
