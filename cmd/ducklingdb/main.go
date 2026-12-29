package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"github.com/duchm1606/ducklingdb/internal/rpc"
	"github.com/duchm1606/ducklingdb/internal/server"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: ducklingdb <start|status|repl> [flags]")
		os.Exit(1)
	}
	switch os.Args[1] {
	case "start":
		runStart(os.Args[2:])
	case "status":
		runStatus(os.Args[2:])
	case "repl":
		runRepl(os.Args[2:])
	default:
		fmt.Fprintf(os.Stderr, "unknown command: %s\n", os.Args[1])
		os.Exit(1)
	}
}

// ── start ────────────────────────────────────────────────────────────────────

func runStart(args []string) {
	fs := flag.NewFlagSet("start", flag.ExitOnError)
	addr := fs.String("addr", ":26257", "address to listen on for other nodes; if they are on other machines, it has to name this one")
	sqlAddr := fs.String("sql-addr", "", "address to listen on for PostgreSQL clients (default: 100 ports above --addr)")
	dataDir := fs.String("data", "", "data directory (required)")
	join := fs.String("join", "", "comma-separated addresses of nodes whose cluster this one is to join; without any, the first start founds a new cluster")
	deadAfter := fs.Duration("dead-after", 30*time.Second, "how long a node may be silent until its replicas are replaced")
	maxRangeBytes := fs.Int64("max-range-bytes", 64<<20, "size from which on a range is split; use the same on all nodes")
	fs.Parse(args)

	if *dataDir == "" {
		log.Fatal("--data is required")
	}
	if *sqlAddr == "" {
		var err error
		if *sqlAddr, err = defaultSQLAddr(*addr); err != nil {
			log.Fatalf("--addr: %v", err)
		}
	}

	n, err := server.NewNode(server.NodeConfig{
		Addr:          *addr,
		SQLAddr:       *sqlAddr,
		DataDir:       *dataDir,
		JoinAddrs:     parseAddrs(*join),
		DeadAfter:     *deadAfter,
		MaxRangeBytes: *maxRangeBytes,
	})
	if err != nil {
		log.Fatal(err)
	}
	n.Start()
	log.Printf("DucklingDB node %d of cluster %x has started", n.NodeID(), n.ClusterID())
	log.Printf("  for other nodes: %s", n.RPCAddr())
	log.Printf("  for SQL clients: %s", n.SQLAddr())
	log.Printf("  data directory:  %s", *dataDir)

	// Block until SIGINT / SIGTERM.
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig

	log.Printf("shutting down node %d…", n.NodeID())
	n.Stop()
	log.Printf("node %d stopped", n.NodeID())
}

// defaultSQLAddr returns the address 100 ports above addr.
func defaultSQLAddr(addr string) (string, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return "", err
	}
	n, err := strconv.ParseUint(port, 10, 16)
	if err != nil {
		return "", err
	}
	if n > 0 { // 0 means any free port
		n += 100
	}
	return net.JoinHostPort(host, strconv.FormatUint(n, 10)), nil
}

// parseAddrs splits a comma-separated address list. ":26257" means localhost.
func parseAddrs(list string) []string {
	var addrs []string
	for _, a := range strings.Split(list, ",") {
		a = strings.TrimSpace(a)
		if a == "" {
			continue
		}
		if strings.HasPrefix(a, ":") {
			a = "127.0.0.1" + a
		}
		addrs = append(addrs, a)
	}
	return addrs
}

// ── status ───────────────────────────────────────────────────────────────────

func runStatus(args []string) {
	fs := flag.NewFlagSet("status", flag.ExitOnError)
	addr := fs.String("addr", ":26257", "address of the node to ask")
	fs.Parse(args)

	conns := rpc.NewContext(nil)
	defer conns.Close()
	conn, err := conns.GRPCDialNode(parseAddrs(*addr)[0])
	if err != nil {
		log.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	st, err := pb.NewInternalClient(conn).Status(ctx, &pb.StatusRequest{})
	if err != nil {
		log.Fatal(err)
	}
	printStatus(os.Stdout, st)
}

func printStatus(out io.Writer, st *pb.StatusResponse) {
	fmt.Fprintf(out, "Cluster %x as seen by node %d\n\n", st.Self.ClusterId, st.Self.NodeId)

	w := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "NODE\tADDRESS\tSTATE\tREPLICAS\tLEADS")
	for _, n := range st.Nodes {
		load := "-\t-" // what it said last is no longer true
		if n.State == pb.NodeStatus_LIVE {
			load = fmt.Sprintf("%d\t%d", n.Load.GetRanges(), n.Load.GetLeads())
		}
		fmt.Fprintf(w, "%d\t%s\t%s\t%s\n", n.NodeId, n.Address, strings.ToLower(n.State.String()), load)
	}
	w.Flush()
	fmt.Fprintln(out)

	if st.RangesError != "" {
		fmt.Fprintf(out, "The ranges cannot be read: %s\n", st.RangesError)
		return
	}
	fmt.Fprintln(w, "RANGE\tREPLICAS ON NODES\tFROM\tTO")
	for _, r := range st.Ranges {
		var on []string
		for _, m := range slices.SortedFunc(slices.Values(r.Replicas), func(a, b *pb.ReplicaDescriptor) int { return int(a.NodeId - b.NodeId) }) {
			node := strconv.Itoa(int(m.NodeId))
			if m.Learner {
				node += " (learner)"
			}
			on = append(on, node)
		}
		from, to := "the start", "the end"
		if len(r.StartKey) > 0 {
			from = strconv.Quote(string(r.StartKey))
		}
		if len(r.EndKey) > 0 {
			to = strconv.Quote(string(r.EndKey))
		}
		fmt.Fprintf(w, "%d\t%s\t%s\t%s\n", r.RangeId, strings.Join(on, ", "), from, to)
	}
	w.Flush()
}
