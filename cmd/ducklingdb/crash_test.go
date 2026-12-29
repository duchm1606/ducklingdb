package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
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

	free, listeners := make([]string, 6), make([]net.Listener, 6)
	for i := range free {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		free[i] = l.Addr().String()
		listeners[i] = l
	}
	for _, l := range listeners { // not earlier, lest a port is handed out twice
		l.Close()
	}
	addrs, sqlAddrs := free[:3], free[3:]
	peers := strings.Join(addrs, ",")

	nodes := make([]*process, 3)
	for i := range nodes {
		log, err := os.Create(filepath.Join(dir, fmt.Sprintf("node%d.log", i+1)))
		if err != nil {
			t.Fatal(err)
		}
		args := []string{bin, "start", "--addr", addrs[i], "--sql-addr", sqlAddrs[i], "--data", filepath.Join(dir, fmt.Sprintf("data%d", i+1)), "--peers", peers}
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

	cli := "postgres://test@" + strings.Join(sqlAddrs, ",") + "/test?sslmode=disable&connect_timeout=2"
	mustExec(t, cli, "CREATE TABLE IF NOT EXISTS t (id INT PRIMARY KEY, v TEXT)")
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
