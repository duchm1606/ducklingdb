package main

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"github.com/duchm1606/ducklingdb/internal/rpc"
)

// process is one ducklingdb server, run as a real OS process so that it can be
// killed without any chance to shut down cleanly.
type process struct {
	t    *testing.T
	args []string
	log  *os.File
	cmd  *exec.Cmd
}

func (p *process) start() {
	p.t.Helper()
	p.cmd = exec.Command(p.args[0], p.args[1:]...)
	p.cmd.Stdout, p.cmd.Stderr = p.log, p.log
	if err := p.cmd.Start(); err != nil {
		p.t.Fatal(err)
	}
}

func (p *process) kill() {
	if p.cmd != nil {
		_ = p.cmd.Process.Kill()
		_ = p.cmd.Wait()
		p.cmd = nil
	}
}

// Kill every node in turn with SIGKILL, twice, so that each one leads, dies, catches up and
// is read back from disk. Then lose one of them for good, and have a new one take its place.
// No acknowledged row may be lost.
func TestClusterSurvivesKillingEveryNode(t *testing.T) {
	if testing.Short() {
		t.Skip("starts real processes")
	}
	dir := t.TempDir()
	bin := filepath.Join(dir, "ducklingdb")
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}

	addrs, sqlAddrs := freeAddrs(t, 4), freeAddrs(t, 4)
	var nodes []*process
	start := func(join string) {
		i := len(nodes)
		log, err := os.Create(filepath.Join(dir, fmt.Sprintf("node%d.log", i+1)))
		if err != nil {
			t.Fatal(err)
		}
		node := &process{t: t, log: log, args: []string{bin, "start", "--addr", addrs[i], "--sql-addr", sqlAddrs[i],
			"--data", filepath.Join(dir, fmt.Sprintf("data%d", i+1)), "--join", join, "--dead-after", "1s"}}
		node.start()
		nodes = append(nodes, node)
		t.Cleanup(func() {
			node.kill()
			log.Close()
			if t.Failed() {
				out, _ := os.ReadFile(log.Name())
				t.Logf("node %d log:\n%s", i+1, out[max(0, len(out)-3000):])
			}
		})
	}
	start("")
	start(addrs[0])
	start(addrs[0])
	waitForReplicas(t, addrs[2], 1, 2, 3)

	cli := "postgres://test@" + strings.Join(sqlAddrs, ",") + "/test?sslmode=disable&connect_timeout=2"
	mustExec(t, cli, "CREATE TABLE IF NOT EXISTS t (id INT PRIMARY KEY, v TEXT)")
	rows := 0
	insert := func(n int) {
		for range n {
			rows++
			mustExec(t, cli, fmt.Sprintf("INSERT INTO t VALUES (%d, 'x')", rows))
		}
	}
	check := func(when string) {
		t.Helper()
		if got := len(mustExec(t, cli, "SELECT * FROM t")); got != rows {
			t.Fatalf("%s: %d rows, want %d", when, got, rows)
		}
	}
	insert(10)

	// Whoever starts a node a second time by mistake must not harm the one that runs.
	if out, err := exec.Command(nodes[0].args[0], nodes[0].args[1:]...).CombinedOutput(); err == nil || !strings.Contains(string(out), "in use") {
		t.Fatalf("starting a node twice: %v\n%s", err, out)
	}

	for round := range 2 {
		for i, node := range nodes {
			node.kill()
			insert(10)
			check(fmt.Sprintf("round %d, node %d down", round+1, i+1))
			node.start()
			waitForPort(t, addrs[i])
		}
	}

	nodes[0].kill()
	start(addrs[1])
	waitForReplicas(t, addrs[3], 2, 3, 4)
	nodes[1].kill()
	insert(10)
	check("nodes 1 and 2 lost, node 4 added")
}

// freeAddrs returns addresses where nothing is listening. Their ports are not among those
// that the system gives to connections, or one of them could take it while a node is down.
// Nor are they among the ones that the tests of package server use.
func freeAddrs(t *testing.T, n int) (addrs []string) {
	t.Helper()
	for range 100 {
		l, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", 30000+rand.IntN(2000)))
		if err != nil {
			continue
		}
		defer l.Close() // not earlier, lest a port is taken twice
		if addrs = append(addrs, l.Addr().String()); len(addrs) == n {
			return addrs
		}
	}
	t.Fatal("no ports are free")
	return nil
}

func waitForPort(t *testing.T, addr string) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if conn, err := net.Dial("tcp", addr); err == nil {
			conn.Close()
			return
		}
	}
	t.Fatalf("nothing is listening on %s", addr)
}

// waitForReplicas waits until the node at addr says that all ranges are on exactly these
// nodes.
func waitForReplicas(t *testing.T, addr string, nodes ...int32) {
	t.Helper()
	conns := rpc.NewContext(nil)
	defer conns.Close()
	conn, err := conns.GRPCDialNode(addr)
	if err != nil {
		t.Fatal(err)
	}
	var st *pb.StatusResponse
	for deadline := time.Now().Add(40 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		st, err = pb.NewInternalClient(conn).Status(ctx, &pb.StatusRequest{})
		cancel()
		done := err == nil && len(st.Ranges) > 0
		for _, r := range st.GetRanges() {
			var on []int32
			for _, m := range r.Replicas {
				if !m.Learner {
					on = append(on, m.NodeId)
				}
			}
			slices.Sort(on)
			done = done && slices.Equal(on, nodes)
		}
		if done {
			return
		}
	}
	t.Fatalf("the ranges are not on nodes %v: %v, %v", nodes, st, err)
}

// mustExec runs sql on the first node that answers until the cluster accepts it.
func mustExec(t *testing.T, cli, sql string) [][][]byte {
	t.Helper()
	var last error
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		rows, err := execOnce(cli, sql)
		if err == nil {
			return rows
		}
		var sqlErr *pgconn.PgError
		if errors.As(err, &sqlErr) {
			if last != nil && sqlErr.Code == "23505" {
				return nil // an earlier attempt succeeded, but its answer was lost
			}
			if sqlErr.Code != "40003" && sqlErr.Code != "57014" {
				t.Fatalf("%s: %v", sql, err)
			}
		}
		last = err
	}
	t.Fatalf("%s: never accepted: %v", sql, last)
	return nil
}

func execOnce(cli, sql string) ([][][]byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := pgconn.Connect(ctx, cli)
	if err != nil {
		return nil, err
	}
	defer conn.Close(ctx)
	results, err := conn.Exec(ctx, sql).ReadAll()
	if err != nil {
		return nil, err
	}
	return results[0].Rows, nil
}
