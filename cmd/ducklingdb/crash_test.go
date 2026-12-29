package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/duchm1606/ducklingdb/internal/client"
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

// Kill every node in turn with SIGKILL, twice, so that each one leads, dies,
// catches up and is read back from disk. No acknowledged row may be lost.
func TestClusterSurvivesKillingEveryNode(t *testing.T) {
	if testing.Short() {
		t.Skip("starts real processes")
	}
	dir := t.TempDir()
	bin := filepath.Join(dir, "ducklingdb")
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}

	addrs := make([]string, 3)
	for i := range addrs {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addrs[i] = l.Addr().String()
		l.Close()
	}
	peers := addrs[0] + "," + addrs[1] + "," + addrs[2]

	nodes := make([]*process, 3)
	for i := range nodes {
		log, err := os.Create(filepath.Join(dir, fmt.Sprintf("node%d.log", i+1)))
		if err != nil {
			t.Fatal(err)
		}
		args := []string{bin, "start", "--addr", addrs[i], "--data", filepath.Join(dir, fmt.Sprintf("data%d", i+1)), "--peers", peers}
		if i > 0 {
			args = append(args, "--join", addrs[0])
		}
		nodes[i] = &process{t: t, args: args, log: log}
		nodes[i].start()
		t.Cleanup(func() {
			nodes[i].kill()
			log.Close()
			if t.Failed() {
				out, _ := os.ReadFile(log.Name())
				t.Logf("node %d log:\n%s", i+1, out[max(0, len(out)-3000):])
			}
		})
		waitForPort(t, addrs[i])
	}

	cli := client.New(addrs...)
	defer cli.Close()
	mustExec(t, cli, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
	rows := 0
	insert := func(n int) {
		for range n {
			rows++
			mustExec(t, cli, fmt.Sprintf("INSERT INTO t VALUES (%d, 'x')", rows))
		}
	}
	insert(10)
	for round := range 2 {
		for i, node := range nodes {
			node.kill()
			insert(10)
			if got := len(mustExec(t, cli, "SELECT * FROM t")); got != rows {
				t.Fatalf("round %d, node %d down: %d rows, want %d", round+1, i+1, got, rows)
			}
			node.start()
			waitForPort(t, addrs[i])
		}
	}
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

// mustExec runs sql until the cluster accepts it. Every statement in this test
// is safe to repeat.
func mustExec(t *testing.T, cli *client.Client, sql string) [][]string {
	t.Helper()
	var last string
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		resp, err := cli.ExecSQL(ctx, sql)
		cancel()
		if err != nil {
			last = err.Error()
			continue
		}
		if resp.Error != "" {
			t.Fatalf("%s: %s", sql, resp.Error)
		}
		rows := make([][]string, len(resp.Rows))
		for i, r := range resp.Rows {
			rows[i] = r.Values
		}
		return rows
	}
	t.Fatalf("%s: never accepted: %s", sql, last)
	return nil
}
