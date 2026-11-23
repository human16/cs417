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
	"strconv"
	"strings"
	"testing"
	"time"
)

const (
	perfDim      = 10
	perfSeconds  = 10
	perfLR       = 0.01
	perfClusterN = 3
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
Helpers the grader substitutes for the official run. We provide
stubs so go build succeeds on the skeleton; they panic or skip if
called locally.
*/

type perfCluster interface {
	CommitCount() int
	Kill()
}

func startPerfCluster(t *testing.T, peers []string) perfCluster {
	t.Skip("perf harness is provided by the grader; skipping in local runs")
	return nil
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
