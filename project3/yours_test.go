/*
yours_test.go

Put your own tests here. Replace the stub below with real end to
end tests as you build out the Clerk and server.
*/

package main

import (
	"fmt"
	"io"
	"net"
	"net/rpc"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ---------- proxy: lets tests cut server-to-server links ----------

type proxy struct {
	ln      net.Listener
	blocked atomic.Bool
	mu      sync.Mutex
	conns   []net.Conn
}

func newProxy(target string) *proxy {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		panic(err)
	}
	p := &proxy{ln: ln}
	cp := func(a, b net.Conn) { io.Copy(a, b); a.Close(); b.Close() }
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			if p.blocked.Load() {
				c.Close()
				continue
			}
			d, err := net.DialTimeout("tcp", target, 100*time.Millisecond)
			if err != nil {
				c.Close()
				continue
			}
			p.mu.Lock()
			p.conns = append(p.conns, c, d)
			p.mu.Unlock()
			go cp(d, c)
			go cp(c, d)
		}
	}()
	return p
}

func (p *proxy) setBlocked(b bool) {
	p.blocked.Store(b)
	if b {
		p.mu.Lock()
		for _, c := range p.conns {
			c.Close()
		}
		p.conns = nil
		p.mu.Unlock()
	}
}

// ---------- helpers ----------

func eventually(t *testing.T, d time.Duration, what string, f func() bool) {
	t.Helper()
	for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(25 * time.Millisecond) {
		if f() {
			return
		}
	}
	t.Fatalf("timed out waiting for: %s", what)
}

// Clerk ops retry forever, so bound them.
func within[T any](t *testing.T, d time.Duration, f func() T) T {
	t.Helper()
	ch := make(chan T, 1)
	go func() { ch <- f() }()
	select {
	case v := <-ch:
		return v
	case <-time.After(d):
		t.Fatalf("operation did not finish in %v", d)
		panic("unreachable")
	}
}

func put(t *testing.T, ck *Clerk, k, v string) {
	t.Helper()
	within(t, 20*time.Second, func() int { ck.Put(k, v); return 0 })
}
func app(t *testing.T, ck *Clerk, k, v string) string {
	t.Helper()
	return within(t, 30*time.Second, func() string { return ck.Append(k, v) })
}
func get(t *testing.T, ck *Clerk, k string) string {
	t.Helper()
	return within(t, 30*time.Second, func() string { return ck.Get(k) })
}
func eq(t *testing.T, what, got, want string) {
	t.Helper()
	if got != want {
		t.Fatalf("%s: got %q want %q", what, got, want)
	}
}

func token(w, j int) string { return fmt.Sprintf("<%d.%d>", w, j) }

// n workers each append `per` unique tokens to key.
func workload(t *testing.T, c *cluster, key string, n, per int) {
	var wg sync.WaitGroup
	for w := 0; w < n; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ck := c.clerk()
			for j := 0; j < per; j++ {
				ck.Append(key, token(w, j))
			}
		}()
	}
	within(t, 60*time.Second, func() int { wg.Wait(); return 0 })
}

// every token exactly once, and in order per worker
func checkTokens(t *testing.T, v string, n, per int) {
	t.Helper()
	for w := 0; w < n; w++ {
		last := -1
		for j := 0; j < per; j++ {
			tok := token(w, j)
			if c := strings.Count(v, tok); c != 1 {
				t.Fatalf("token %s appears %d times (want 1)", tok, c)
			}
			if idx := strings.Index(v, tok); idx < last {
				t.Fatalf("token %s out of order", tok)
			} else {
				last = idx
			}
		}
	}
}

// ---------- cluster harness ----------

type cluster struct {
	t       *testing.T
	n       int
	dir     string
	addrs   []string // real listen addresses (what clerks use)
	peers   [][]string
	proxies [][]*proxy // proxies[from][to]
	servers []*KVServer
	lns     []net.Listener // nil while a server is stopped
}

func newCluster(t *testing.T, n int) *cluster {
	c := &cluster{t: t, n: n, dir: t.TempDir(), addrs: make([]string, n), lns: make([]net.Listener, n),
		proxies: make([][]*proxy, n), peers: make([][]string, n), servers: make([]*KVServer, n)}
	// Bind real listeners up front so no other socket can grab the ports.
	for i := range c.lns {
		c.lns[i] = c.listen("127.0.0.1:0")
		c.addrs[i] = c.lns[i].Addr().String()
	}
	for i := range c.peers {
		c.proxies[i], c.peers[i] = make([]*proxy, n), make([]string, n)
		for j := range c.peers[i] {
			if i == j {
				c.peers[i][j] = c.addrs[i]
				continue
			}
			c.proxies[i][j] = newProxy(c.addrs[j])
			c.peers[i][j] = c.proxies[i][j].ln.Addr().String()
		}
	}
	for i := range c.servers {
		c.start(i)
	}
	t.Cleanup(c.shutdown)
	return c
}

func (c *cluster) listen(addr string) net.Listener {
	for try := 0; ; try++ {
		ln, err := net.Listen("tcp", addr)
		if err == nil {
			return ln
		}
		if try >= 100 {
			c.t.Fatal(err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (c *cluster) dataDir(i int) string { return filepath.Join(c.dir, fmt.Sprint(i)) }

func (c *cluster) start(i int) {
	kv := MakeKVServer(c.peers[i], i, c.dataDir(i))
	srv := rpc.NewServer()
	if err := srv.RegisterName("KVServer", kv); err != nil {
		c.t.Fatal(err)
	}
	if c.lns[i] == nil { // restart after stop: rebind the same port
		c.lns[i] = c.listen(c.addrs[i])
	}
	c.servers[i] = kv
	go srv.Accept(c.lns[i])
}

// stop simulates a crash: Kill, stop listening.
func (c *cluster) stop(i int) {
	c.servers[i].Kill()
	c.lns[i].Close()
	c.lns[i] = nil
	time.Sleep(150 * time.Millisecond) // let old goroutines notice isDead
}

func (c *cluster) wipe(i int) { os.RemoveAll(c.dataDir(i)) }

func (c *cluster) shutdown() {
	for i, kv := range c.servers {
		kv.Kill()
		if c.lns[i] != nil {
			c.lns[i].Close()
		}
	}
	for _, row := range c.proxies {
		for _, p := range row {
			if p != nil {
				p.setBlocked(true)
				p.ln.Close()
			}
		}
	}
	time.Sleep(400 * time.Millisecond) // longest election timeout is 300ms
}

func (c *cluster) partition(i int, cut bool) {
	for a := 0; a < c.n; a++ {
		for b := 0; b < c.n; b++ {
			if a != b && (a == i || b == i) {
				c.proxies[a][b].setBlocked(cut)
			}
		}
	}
}

// leader returns a live server whose role is Leader, skipping `excluding`; -1 if none.
func (c *cluster) leader(excluding ...int) int {
	for i, kv := range c.servers {
		if slices.Contains(excluding, i) || kv.isDead() {
			continue
		}
		kv.mu.Lock()
		r := kv.role
		kv.mu.Unlock()
		if r == Leader {
			return i
		}
	}
	return -1
}

func (c *cluster) waitLeader(excluding ...int) (l int) {
	eventually(c.t, 5*time.Second, "a leader", func() bool { l = c.leader(excluding...); return l >= 0 })
	return
}

func (c *cluster) value(i int, key string) string {
	kv := c.servers[i]
	kv.mu.Lock()
	defer kv.mu.Unlock()
	return kv.data[key]
}

// all live replicas (except skip) converge to want
func (c *cluster) waitConverged(key, want string, skip ...int) {
	eventually(c.t, 10*time.Second, "replicas converge on "+key, func() bool {
		for i := range c.servers {
			if !slices.Contains(skip, i) && c.value(i, key) != want {
				return false
			}
		}
		return true
	})
}

func (c *cluster) clerk() *Clerk { return MakeClerk(c.addrs) }

// ---------- raw requests: reuse a fixed (ClerkId, Seq) like a real retry ----------

func rawRequest(addr string, args ClientArgs) (ClientReply, bool) {
	conn, err := net.DialTimeout("tcp", addr, 200*time.Millisecond)
	if err != nil {
		return ClientReply{}, false
	}
	cl := rpc.NewClient(conn)
	defer cl.Close()
	var reply ClientReply
	call := cl.Go("KVServer.ClientRequest", args, &reply, make(chan *rpc.Call, 1))
	select {
	case <-call.Done:
		return reply, call.Error == nil
	case <-time.After(3 * time.Second):
		return reply, false
	}
}

// resend the identical request to every server until one accepts it
func rawRetry(t *testing.T, c *cluster, args ClientArgs) ClientReply {
	t.Helper()
	for end := time.Now().Add(30 * time.Second); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		for _, a := range c.addrs {
			if r, ok := rawRequest(a, args); ok && (r.Err == OK || r.Err == ErrNoKey) {
				return r
			}
		}
	}
	t.Fatal("request never succeeded")
	return ClientReply{}
}

// ---------- tests ----------

func TestExample(t *testing.T) {
	ck := MakeClerk([]string{"localhost:9001"})
	_ = ck
	t.Log("stub test, replace with your own")
}

func TestBasic(t *testing.T) {
	c := newCluster(t, 3)
	ck := c.clerk()
	put(t, ck, "x", "7")
	eq(t, "get", get(t, ck, "x"), "7")
	eq(t, "append prior", app(t, ck, "x", "42"), "7")
	eq(t, "get", get(t, ck, "x"), "742")
	eq(t, "missing key", get(t, ck, "missing"), "")
	c.waitConverged("x", "742")
}

func TestConcurrentNoFailures(t *testing.T) {
	c := newCluster(t, 3)
	workload(t, c, "k", 4, 25)
	checkTokens(t, get(t, c.clerk(), "k"), 4, 25)
}

func TestEightClerks1000Writes(t *testing.T) {
	c := newCluster(t, 3)
	workload(t, c, "k", 8, 125)
	v := get(t, c.clerk(), "k")
	checkTokens(t, v, 8, 125)
	c.waitConverged("k", v)
}

func TestRetriedPutAppliesOnce(t *testing.T) {
	c := newCluster(t, 3)
	ck := c.clerk()
	dup := ClientArgs{Op: OpPut, Key: "x", Value: "first", ClerkId: 1 << 40, Seq: 1}
	rawRetry(t, c, dup)
	put(t, ck, "x", "second")
	rawRetry(t, c, dup) // the "lost reply" retry arrives late
	eq(t, "x", get(t, ck, "x"), "second")
	c.waitConverged("x", "second")
}

// reply was delivered, then the leader died; the client retries the same request
func TestRetriedAppendAcrossLeaderCrash(t *testing.T) {
	c := newCluster(t, 3)
	ck := c.clerk()
	put(t, ck, "x", "7")
	args := ClientArgs{Op: OpAppend, Key: "x", Value: "42", ClerkId: 1 << 41, Seq: 1}
	eq(t, "first prior", rawRetry(t, c, args).Value, "7")

	l := c.waitLeader()
	c.stop(l)
	c.waitLeader()

	eq(t, "retry prior", rawRetry(t, c, args).Value, "7")
	eq(t, "x (append applied twice?)", get(t, ck, "x"), "742")
	c.waitConverged("x", "742", l)
}

// first attempt hits a cut-off leader and never commits; the retry reaches
// the new leader and must apply exactly once
func TestRetriedAppendAfterPartitionedAttempt(t *testing.T) {
	c := newCluster(t, 3)
	put(t, c.clerk(), "x", "7")

	old := c.waitLeader()
	c.partition(old, true)
	args := ClientArgs{Op: OpAppend, Key: "x", Value: "42", ClerkId: 1 << 42, Seq: 1}
	if r, ok := rawRequest(c.addrs[old], args); ok && r.Err == OK {
		t.Fatal("isolated leader acknowledged a write")
	}
	c.waitLeader(old)

	eq(t, "retry prior", rawRetry(t, c, args).Value, "7")
	c.partition(old, false)
	c.waitConverged("x", "742") // exactly once, including on the old leader
}

func TestKillLeader(t *testing.T) {
	c := newCluster(t, 3)
	ck := c.clerk()
	put(t, ck, "x", "7")
	old := c.waitLeader()
	c.stop(old)
	c.waitLeader(old)
	app(t, ck, "x", "42")
	eq(t, "x", get(t, ck, "x"), "742")
	c.waitConverged("x", "742", old)
}

func TestKillLeaderUnderLoad(t *testing.T) {
	c := newCluster(t, 3)
	done := make(chan struct{})
	go func() {
		time.Sleep(300 * time.Millisecond)
		c.stop(c.waitLeader())
		close(done)
	}()
	workload(t, c, "k", 3, 30)
	<-done
	checkTokens(t, get(t, c.clerk(), "k"), 3, 30)
}

func TestTwoFailuresFiveNodes(t *testing.T) {
	c := newCluster(t, 5)
	ck := c.clerk()
	put(t, ck, "x", "0")
	var dead []int
	for _, v := range []string{"1", "2"} {
		l := c.waitLeader()
		c.stop(l)
		dead = append(dead, l)
		c.waitLeader() // dead servers are skipped
		app(t, ck, "x", v)
	}
	eq(t, "x", get(t, ck, "x"), "012")
	c.waitConverged("x", "012", dead...)
}

func TestPartitionLeader(t *testing.T) {
	c := newCluster(t, 3)
	ck := c.clerk()
	put(t, ck, "x", "7")
	old := c.waitLeader()
	c.partition(old, true)
	c.waitLeader(old) // majority side elects a new leader

	app(t, ck, "x", "42") // must not commit on the isolated old leader
	eq(t, "x", get(t, ck, "x"), "742")
	eq(t, "isolated leader's x", c.value(old, "x"), "7")

	c.partition(old, false)
	c.waitConverged("x", "742") // old leader's uncommitted entries get overwritten
}

func TestPartitionLeaderUnderLoad(t *testing.T) {
	c := newCluster(t, 3)
	done := make(chan struct{})
	go func() {
		time.Sleep(300 * time.Millisecond)
		l := c.waitLeader()
		c.partition(l, true)
		time.Sleep(2 * time.Second)
		c.partition(l, false)
		close(done)
	}()
	workload(t, c, "k", 3, 30)
	<-done
	checkTokens(t, get(t, c.clerk(), "k"), 3, 30)
}

func TestRestartSameDisk(t *testing.T) {
	c := newCluster(t, 3)
	ck := c.clerk()
	put(t, ck, "x", "7")
	for i := 0; i < 3; i++ {
		c.stop(i)
		app(t, ck, "x", fmt.Sprint(i))
		c.start(i) // same dataDir
		want := "7" + "012"[:i+1]
		c.waitConverged("x", want)
		eq(t, fmt.Sprintf("after restarting %d", i), get(t, ck, "x"), want)
	}
}

func TestRestartAllSameDisk(t *testing.T) {
	c := newCluster(t, 3)
	ck := c.clerk()
	put(t, ck, "x", "7")
	app(t, ck, "x", "42")
	for i := 0; i < 3; i++ {
		c.stop(i)
	}
	for i := 0; i < 3; i++ {
		c.start(i)
	}
	eq(t, "x", get(t, c.clerk(), "x"), "742")
}

func TestRestartEmptyDisk(t *testing.T) {
	c := newCluster(t, 3)
	ck := c.clerk()
	put(t, ck, "x", "7")
	app(t, ck, "x", "42")

	victim := (c.waitLeader() + 1) % 3 // always a follower
	c.stop(victim)
	c.wipe(victim)
	app(t, ck, "x", "!")
	c.start(victim)

	c.waitConverged("x", "742!") // wiped replica rebuilds from the leader
	eq(t, "x", get(t, ck, "x"), "742!")
}

func TestLongWorkload(t *testing.T) {
	c := newCluster(t, 3)
	workload(t, c, "k", 4, 100)
	v := get(t, c.clerk(), "k")
	checkTokens(t, v, 4, 100)
	c.waitConverged("k", v)

	// Restart a replica mid-history; it must still converge.
	c.stop(0)
	c.start(0)
	c.waitConverged("k", v)

	snapIndex := func(i int) (snap, n int) {
		kv := c.servers[i]
		kv.mu.Lock()
		defer kv.mu.Unlock()
		return kv.snapshotIndex, len(kv.log)
	}
	// log must stay bounded: compaction ran on every replica
	for i := 0; i < 3; i++ {
		if snap, n := snapIndex(i); snap == 0 || n > 3*compactEvery {
			t.Fatalf("server %d: snapIndex=%d len(log)=%d, compaction not working", i, snap, n)
		}
	}

	// a wiped replica must catch up from a snapshot
	c.stop(2)
	c.wipe(2)
	workload(t, c, "k2", 2, 100)
	c.start(2)
	c.waitConverged("k2", get(t, c.clerk(), "k2"))
	if snap, _ := snapIndex(2); snap == 0 {
		t.Fatal("wiped replica caught up without a snapshot")
	}
}
