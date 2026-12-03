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
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestExample(t *testing.T) {
	ck := MakeClerk([]string{"localhost:9001"})
	_ = ck
	t.Log("stub test, replace with your own")
}

// ---------- proxy: lets tests cut server-to-server links ----------

type proxy struct {
	ln      net.Listener
	target  string
	blocked atomic.Bool
	mu      sync.Mutex
	conns   []net.Conn
}

func newProxy(target string) *proxy {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		panic(err)
	}
	p := &proxy{ln: ln, target: target}
	go p.loop()
	return p
}

func (p *proxy) loop() {
	for {
		c, err := p.ln.Accept()
		if err != nil {
			return
		}
		if p.blocked.Load() {
			c.Close()
			continue
		}
		d, err := net.DialTimeout("tcp", p.target, 100*time.Millisecond)
		if err != nil {
			c.Close()
			continue
		}
		p.mu.Lock()
		p.conns = append(p.conns, c, d)
		p.mu.Unlock()
		go func() { io.Copy(d, c); d.Close(); c.Close() }()
		go func() { io.Copy(c, d); d.Close(); c.Close() }()
	}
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
	c := &cluster{t: t, n: n, dir: t.TempDir()}
	c.addrs = make([]string, n)
	c.lns = make([]net.Listener, n)
	// Bind the real listeners now and keep them, so no other socket
	// can grab the port between choosing it and using it.
	for i := 0; i < n; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		c.lns[i] = ln
		c.addrs[i] = ln.Addr().String()
	}
	c.proxies = make([][]*proxy, n)
	c.peers = make([][]string, n)
	for i := 0; i < n; i++ {
		c.proxies[i] = make([]*proxy, n)
		c.peers[i] = make([]string, n)
		for j := 0; j < n; j++ {
			if i == j {
				c.peers[i][j] = c.addrs[i]
				continue
			}
			c.proxies[i][j] = newProxy(c.addrs[j])
			c.peers[i][j] = c.proxies[i][j].ln.Addr().String()
		}
	}
	c.servers = make([]*KVServer, n)
	for i := 0; i < n; i++ {
		c.start(i)
	}
	t.Cleanup(c.shutdown)
	return c
}

func (c *cluster) dataDir(i int) string { return filepath.Join(c.dir, fmt.Sprint(i)) }

func (c *cluster) start(i int) {
	kv := MakeKVServer(c.peers[i], i, c.dataDir(i))
	srv := rpc.NewServer()
	if err := srv.RegisterName("KVServer", kv); err != nil {
		c.t.Fatal(err)
	}
	ln := c.lns[i]
	if ln == nil { // restart after stop: rebind the same port
		var err error
		for try := 0; try < 100; try++ {
			ln, err = net.Listen("tcp", c.addrs[i])
			if err == nil {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		if err != nil {
			c.t.Fatal(err)
		}
	}
	c.servers[i], c.lns[i] = kv, ln
	go srv.Accept(ln)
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
	for i := range c.servers {
		c.servers[i].Kill()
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

// leader returns the index of a live server whose role is Leader,
// skipping any index in excluding. Returns -1 if none.
func (c *cluster) leader(excluding ...int) int {
outer:
	for i, kv := range c.servers {
		for _, e := range excluding {
			if e == i {
				continue outer
			}
		}
		if kv.isDead() {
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

func (c *cluster) waitLeader(excluding ...int) int {
	var l int
	eventually(c.t, 5*time.Second, "a leader", func() bool {
		l = c.leader(excluding...)
		return l >= 0
	})
	return l
}

func (c *cluster) value(i int, key string) string {
	kv := c.servers[i]
	kv.mu.Lock()
	defer kv.mu.Unlock()
	return kv.data[key]
}

// all live replicas (except skip) converge to the same value
func (c *cluster) waitConverged(key, want string, skip ...int) {
	eventually(c.t, 10*time.Second, "replicas converge on "+key, func() bool {
	outer:
		for i := range c.servers {
			for _, s := range skip {
				if s == i {
					continue outer
				}
			}
			if c.value(i, key) != want {
				return false
			}
		}
		return true
	})
}

func (c *cluster) clerk() *Clerk { return MakeClerk(c.addrs) }

// ---------- helpers ----------

func eventually(t *testing.T, d time.Duration, what string, f func() bool) {
	t.Helper()
	end := time.Now().Add(d)
	for time.Now().Before(end) {
		if f() {
			return
		}
		time.Sleep(25 * time.Millisecond)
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
		t.Fatalf("clerk operation did not finish in %v", d)
		var z T
		return z
	}
}

func get(t *testing.T, ck *Clerk, k string) string {
	return within(t, 30*time.Second, func() string { return ck.Get(k) })
}

func token(w, j int) string { return fmt.Sprintf("<%d.%d>", w, j) }

// n workers each append `per` unique tokens to key.
func workload(t *testing.T, c *cluster, key string, n, per int) {
	var wg sync.WaitGroup
	for w := 0; w < n; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			ck := c.clerk()
			for j := 0; j < per; j++ {
				ck.Append(key, token(w, j))
			}
		}(w)
	}
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(60 * time.Second):
		t.Fatal("workload did not finish")
	}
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
			idx := strings.Index(v, tok)
			if idx < last {
				t.Fatalf("token %s out of order", tok)
			}
			last = idx
		}
	}
}

// ---------- tests ----------

func TestEightClerks1000Writes(t *testing.T) {
	c := newCluster(t, 3)
	workload(t, c, "k", 8, 125) // 1000 appends
	v := get(t, c.clerk(), "k")
	checkTokens(t, v, 8, 125)
	c.waitConverged("k", v) // identical on every replica
}

func TestRetriedPutAppliesOnce(t *testing.T) {
	c := newCluster(t, 3)
	ck := c.clerk()
	dup := ClientArgs{Op: OpPut, Key: "x", Value: "first", ClerkId: 1 << 40, Seq: 1}
	rawRetry(t, c, dup)
	within(t, 20*time.Second, func() int { ck.Put("x", "second"); return 0 })
	rawRetry(t, c, dup) // the "lost reply" retry arrives late
	if v := get(t, ck, "x"); v != "second" {
		t.Fatalf("retried Put applied twice: x=%q want second", v)
	}
	c.waitConverged("x", "second")
}

// reply was delivered, then the leader died; the client retries the same request
func TestRetriedAppendAcrossLeaderCrash(t *testing.T) {
	c := newCluster(t, 3)
	ck := c.clerk()
	within(t, 20*time.Second, func() int { ck.Put("x", "7"); return 0 })

	args := ClientArgs{Op: OpAppend, Key: "x", Value: "42", ClerkId: 1 << 41, Seq: 1}
	first := rawRetry(t, c, args)
	if first.Value != "7" {
		t.Fatalf("first prior %q want 7", first.Value)
	}

	l := c.waitLeader()
	c.stop(l)
	c.waitLeader()

	second := rawRetry(t, c, args)
	if second.Value != first.Value {
		t.Fatalf("retry returned prior %q, first attempt returned %q", second.Value, first.Value)
	}
	if v := get(t, ck, "x"); v != "742" {
		t.Fatalf("got %q want 742 (append applied twice?)", v)
	}
	c.waitConverged("x", "742", l)
}

// first attempt goes to a leader that is cut off, so it never commits;
// the retry reaches the new leader and must apply exactly once
func TestRetriedAppendAfterPartitionedAttempt(t *testing.T) {
	c := newCluster(t, 3)
	ck := c.clerk()
	within(t, 20*time.Second, func() int { ck.Put("x", "7"); return 0 })

	old := c.waitLeader()
	c.partition(old, true)
	args := ClientArgs{Op: OpAppend, Key: "x", Value: "42", ClerkId: 1 << 42, Seq: 1}
	if r, ok := rawRequest(c.addrs[old], args); ok && r.Err == OK {
		t.Fatal("isolated leader acknowledged a write")
	}
	c.waitLeader(old)

	r := rawRetry(t, c, args)
	if r.Value != "7" {
		t.Fatalf("retry prior %q want 7", r.Value)
	}
	c.partition(old, false)
	c.waitConverged("x", "742") // exactly once, on all replicas including the old leader
}
func TestTwoFailuresFiveNodes(t *testing.T) {
	c := newCluster(t, 5)
	ck := c.clerk()
	within(t, 20*time.Second, func() int { ck.Put("x", "0"); return 0 })

	l1 := c.waitLeader()
	c.stop(l1)
	c.waitLeader() // dead servers are skipped
	within(t, 30*time.Second, func() string { return ck.Append("x", "1") })

	l2 := c.waitLeader()
	c.stop(l2)
	c.waitLeader()
	within(t, 30*time.Second, func() string { return ck.Append("x", "2") })

	if v := get(t, ck, "x"); v != "012" {
		t.Fatalf("got %q want 012", v)
	}
	c.waitConverged("x", "012", l1, l2)
}

func TestBasic(t *testing.T) {
	c := newCluster(t, 3)
	ck := c.clerk()
	within(t, 20*time.Second, func() int { ck.Put("x", "7"); return 0 })
	if v := get(t, ck, "x"); v != "7" {
		t.Fatalf("got %q want 7", v)
	}
	if prior := within(t, 20*time.Second, func() string { return ck.Append("x", "42") }); prior != "7" {
		t.Fatalf("append prior %q want 7", prior)
	}
	if v := get(t, ck, "x"); v != "742" {
		t.Fatalf("got %q want 742", v)
	}
	if v := get(t, ck, "missing"); v != "" {
		t.Fatalf("missing key gave %q", v)
	}
	c.waitConverged("x", "742")
}

func TestConcurrentNoFailures(t *testing.T) {
	c := newCluster(t, 3)
	workload(t, c, "k", 4, 25)
	checkTokens(t, get(t, c.clerk(), "k"), 4, 25)
}

func TestKillLeader(t *testing.T) {
	c := newCluster(t, 3)
	ck := c.clerk()
	within(t, 20*time.Second, func() int { ck.Put("x", "7"); return 0 })

	old := c.waitLeader()
	c.stop(old)
	c.waitLeader(old)

	within(t, 20*time.Second, func() string { return ck.Append("x", "42") })
	if v := get(t, ck, "x"); v != "742" {
		t.Fatalf("got %q want 742", v)
	}
	c.waitConverged("x", "742", old)
}

func TestKillLeaderUnderLoad(t *testing.T) {
	c := newCluster(t, 3)
	done := make(chan struct{})
	go func() {
		time.Sleep(300 * time.Millisecond)
		l := c.waitLeader()
		c.stop(l)
		close(done)
	}()
	workload(t, c, "k", 3, 30)
	<-done
	checkTokens(t, get(t, c.clerk(), "k"), 3, 30)
}

func TestPartitionLeader(t *testing.T) {
	c := newCluster(t, 3)
	ck := c.clerk()
	within(t, 20*time.Second, func() int { ck.Put("x", "7"); return 0 })

	old := c.waitLeader()
	c.partition(old, true)
	c.waitLeader(old) // majority side elects a new leader

	// Clerk may try the isolated old leader first; it must not commit there.
	within(t, 30*time.Second, func() string { return ck.Append("x", "42") })
	if v := get(t, ck, "x"); v != "742" {
		t.Fatalf("got %q want 742", v)
	}
	if v := c.value(old, "x"); v != "7" {
		t.Fatalf("isolated leader applied something it should not have: %q", v)
	}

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
	within(t, 20*time.Second, func() int { ck.Put("x", "7"); return 0 })

	for i := 0; i < 3; i++ {
		c.stop(i)
		within(t, 30*time.Second, func() string { return ck.Append("x", fmt.Sprint(i)) })
		c.start(i) // same dataDir
		want := "7" + "0123"[:i+1]
		c.waitConverged("x", want)
		if v := get(t, ck, "x"); v != want {
			t.Fatalf("after restarting %d: got %q want %q", i, v, want)
		}
	}
}

func TestRestartAllSameDisk(t *testing.T) {
	c := newCluster(t, 3)
	ck := c.clerk()
	within(t, 20*time.Second, func() int { ck.Put("x", "7"); return 0 })
	within(t, 20*time.Second, func() string { return ck.Append("x", "42") })
	for i := 0; i < 3; i++ {
		c.stop(i)
	}
	for i := 0; i < 3; i++ {
		c.start(i)
	}
	if v := get(t, c.clerk(), "x"); v != "742" {
		t.Fatalf("got %q want 742", v)
	}
}

func TestRestartEmptyDisk(t *testing.T) {
	c := newCluster(t, 3)
	ck := c.clerk()
	within(t, 20*time.Second, func() int { ck.Put("x", "7"); return 0 })
	within(t, 20*time.Second, func() string { return ck.Append("x", "42") })

	l := c.waitLeader()
	victim := (l + 1) % 3 // always a follower
	c.stop(victim)
	c.wipe(victim)
	within(t, 20*time.Second, func() string { return ck.Append("x", "!") })
	c.start(victim)

	c.waitConverged("x", "742!") // wiped replica rebuilds from the leader
	if v := get(t, ck, "x"); v != "742!" {
		t.Fatalf("got %q want 742!", v)
	}
}

func TestLongWorkload(t *testing.T) {
	c := newCluster(t, 3)
	workload(t, c, "k", 4, 100)
	v := get(t, c.clerk(), "k")
	checkTokens(t, v, 4, 100)
	c.waitConverged("k", v)

	// Restart a replica mid-history and make sure it still converges.
	c.stop(0)
	c.start(0)
	c.waitConverged("k", v)

	// log must stay bounded: compaction ran on every replica
	for i := 0; i < 3; i++ {
		kv := c.servers[i]
		kv.mu.Lock()
		n, snap := len(kv.log), kv.snapIndex
		kv.mu.Unlock()
		if snap == 0 || n > 3*compactEvery {
			t.Fatalf("server %d: snapIndex=%d len(log)=%d, compaction not working", i, snap, n)
		}
	}

	// a wiped replica must catch up from a snapshot
	c.stop(2)
	c.wipe(2)
	workload(t, c, "k2", 2, 100)
	c.start(2)
	v2 := get(t, c.clerk(), "k2")
	c.waitConverged("k2", v2)
	c.servers[2].mu.Lock()
	snap := c.servers[2].snapIndex
	c.servers[2].mu.Unlock()
	if snap == 0 {
		t.Fatalf("wiped replica caught up without a snapshot")
	}
}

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
	end := time.Now().Add(30 * time.Second)
	for time.Now().Before(end) {
		for _, a := range c.addrs {
			if r, ok := rawRequest(a, args); ok && (r.Err == OK || r.Err == ErrNoKey) {
				return r
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("request never succeeded")
	return ClientReply{}
}
