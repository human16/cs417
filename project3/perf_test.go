/*
perf_test.go

Performance scenario. Do not modify. Run on iLab with:

    go test -run Perf . 2>&1 | tee perf.out

The last printed line gives the number you put in Report.md:

    PERF  sgd_steps_per_sec=<n>  commits_per_sec=<m>

Workload is a 10 dimensional linear regression SGD loop against a
3 server cluster on localhost. Each step does one Get and one Put
on the "model" key. We measure throughput over a fixed duration and
check that the loss converged.

This file does not compile until the Clerk is implemented; the test
runner skips it unless -run Perf is passed.
*/

package main

import (
	"math/rand"
	"net"
	"net/rpc"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const (
	perfDim      = 10
	perfSeconds  = 10
	perfLR       = 0.01
	perfClusterN = 3

	/*
	   The cluster binds perfBasePort, +1 and +2 on localhost. iLab is
	   shared, so these may already be taken by another student or by
	   your own earlier run that has not exited yet. If the test fails
	   with a listen error, change perfBasePort to another free port
	   above 1024 and run again. This is the one value in this file you
	   are allowed to edit; it does not affect your score.
	*/
	perfBasePort = 19100
)

func TestPerf(t *testing.T) {
	t.Logf("P3 perf scenario: %d server cluster, %d dim SGD, %ds budget",
		perfClusterN, perfDim, perfSeconds)

	peers := make([]string, perfClusterN)
	for i := range peers {
		peers[i] = "localhost:" + strconv.Itoa(perfBasePort+i)
	}

	cluster := startPerfCluster(t, peers)
	defer cluster.Kill()

	ck := MakeClerk(peers)

	/* seed initial weights */
	initial := strings.Repeat("0.0 ", perfDim)
	ck.Put("model", strings.TrimSpace(initial))

	rng := rand.New(rand.NewSource(1))
	steps := 0
	commits0 := cluster.CommitCount()
	t0 := time.Now()
	deadline := t0.Add(perfSeconds * time.Second)

	for time.Now().Before(deadline) {
		raw := ck.Get("model")
		w := parseVec(raw, perfDim)

		/* one SGD step on a random minibatch */
		x := make([]float64, perfDim)
		for i := range x {
			x[i] = rng.NormFloat64()
		}
		y := 1.5*x[0] - 2.0*x[1] + 0.3
		pred := 0.0
		for i := range w {
			pred += w[i] * x[i]
		}
		for i := range w {
			w[i] -= perfLR * (pred - y) * x[i]
		}

		ck.Put("model", vecString(w))
		steps++
	}

	dt := time.Since(t0).Seconds()
	commits := cluster.CommitCount() - commits0

	/* did we converge? */
	w := parseVec(ck.Get("model"), perfDim)
	loss := 0.0
	for _, v := range w {
		loss += v * v
	}
	if loss > 1e6 {
		t.Fatalf("loss diverged (|w|^2 = %g); replication is dropping updates", loss)
	}

	sgd := float64(steps) / dt
	rps := float64(commits) / dt
	t.Logf("PERF  sgd_steps_per_sec=%.1f  commits_per_sec=%.1f", sgd, rps)
	/* keep this output format; the grader greps for it */
}

/*
Live three server cluster, in process. Each server is built with
MakeKVServer and registered on its OWN rpc.Server: three KVServers
in one process would collide on the service name if they shared
rpc.DefaultServer.

CommitCount is optional. If your server implements

    func (kv *KVServer) CommitCount() int

returning the number of entries it has committed, you get a real
commits_per_sec. If it does not, that figure reads 0.0 and the SGD
rate is still measured.
*/

type perfCluster interface {
	CommitCount() int
	Kill()
}

type commitCounter interface {
	CommitCount() int
}

type liveCluster struct {
	servers   []*KVServer
	listeners []net.Listener
	dirs      []string
	done      int32
}

func (c *liveCluster) CommitCount() int {
	n := 0
	for _, kv := range c.servers {
		if cc, ok := interface{}(kv).(commitCounter); ok {
			n += cc.CommitCount()
		}
	}
	return n
}

func (c *liveCluster) Kill() {
	atomic.StoreInt32(&c.done, 1)
	for _, kv := range c.servers {
		if kv != nil {
			kv.Kill()
		}
	}
	for _, l := range c.listeners {
		if l != nil {
			l.Close()
		}
	}
	for _, d := range c.dirs {
		os.RemoveAll(d)
	}
}

func startPerfCluster(t *testing.T, peers []string) perfCluster {
	c := &liveCluster{}

	for i, addr := range peers {
		dir, err := os.MkdirTemp("", "p3perf")
		if err != nil {
			c.Kill()
			t.Fatalf("mkdtemp: %v", err)
		}
		c.dirs = append(c.dirs, dir)

		kv := MakeKVServer(peers, i, dir)
		if kv == nil {
			c.Kill()
			t.Fatalf("MakeKVServer returned nil for peer %d", i)
		}
		c.servers = append(c.servers, kv)

		srv := rpc.NewServer()
		if err := srv.Register(kv); err != nil {
			c.Kill()
			t.Fatalf("register peer %d: %v", i, err)
		}

		l, err := net.Listen("tcp", addr)
		if err != nil {
			c.Kill()
			t.Fatalf("listen %s: %v\n"+
				"The port is in use. Change perfBasePort near the top of "+
				"this file to another free port above 1024 and run again.",
				addr, err)
		}
		c.listeners = append(c.listeners, l)

		go func(srv *rpc.Server, l net.Listener) {
			for {
				conn, err := l.Accept()
				if err != nil {
					if atomic.LoadInt32(&c.done) != 0 {
						return
					}
					continue
				}
				go srv.ServeConn(conn)
			}
		}(srv, l)
	}

	/* give elections a moment to settle before the workload starts */
	time.Sleep(time.Second)
	return c
}

func parseVec(s string, dim int) []float64 {
	parts := strings.Fields(s)
	v := make([]float64, dim)
	for i := 0; i < dim && i < len(parts); i++ {
		f, _ := strconv.ParseFloat(parts[i], 64)
		v[i] = f
	}
	return v
}

func vecString(v []float64) string {
	parts := make([]string, len(v))
	for i, x := range v {
		parts[i] = strconv.FormatFloat(x, 'g', 6, 64)
	}
	return strings.Join(parts, " ")
}
