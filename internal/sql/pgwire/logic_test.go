package pgwire_test

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/duchm1606/ducklingdb/internal/server"
)

var (
	postgres = flag.String("postgres", "", "run the logic tests against the PostgreSQL server at this URL instead of DucklingDB")
	rewrite  = flag.Bool("rewrite", false, "store the results of the logic tests as the expected ones")
)

// startNode runs a cluster of one node and returns the URL for clients. Ranges are so small
// that tables, and most statements, are spread over several.
func startNode(t *testing.T, maxRangeBytes int64) string {
	t.Helper()
	n, err := server.NewNode(server.NodeConfig{
		Addr: "127.0.0.1:0", SQLAddr: "127.0.0.1:0", DataDir: t.TempDir(),
		MaxRangeBytes: maxRangeBytes,
	})
	if err != nil {
		t.Fatal(err)
	}
	n.Start()
	t.Cleanup(n.Stop)
	return "postgres://test@" + n.SQLAddr() + "/test?sslmode=disable"
}

func connect(t *testing.T, url string) *pgconn.PgConn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	conn, err := pgconn.Connect(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close(context.Background()) })
	return conn
}

// query runs SQL and returns its results in a readable form.
func query(t *testing.T, conn *pgconn.PgConn, sql string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	results, err := conn.Exec(ctx, sql).ReadAll()
	var out strings.Builder
	for _, res := range results {
		if res.Err != nil {
			continue // the same as err
		}
		if res.FieldDescriptions != nil {
			for i, f := range res.FieldDescriptions {
				if i > 0 {
					out.WriteString(" | ")
				}
				out.WriteString(f.Name)
			}
			out.WriteString("\n")
		}
		for _, row := range res.Rows {
			for i, value := range row {
				if i > 0 {
					out.WriteString(" | ")
				}
				switch {
				case value == nil:
					out.WriteString("NULL")
				case len(value) == 0:
					out.WriteString("''")
				default:
					out.Write(value)
				}
			}
			out.WriteString("\n")
		}
		fmt.Fprintln(&out, res.CommandTag)
	}
	var sqlErr *pgconn.PgError
	if errors.As(err, &sqlErr) {
		fmt.Fprintf(&out, "ERROR %s\n", sqlErr.Code)
	} else if err != nil {
		t.Fatalf("%s\n%v", sql, err)
	}
	return out.String()
}

const (
	separator    = "\n----\n"
	onlyDuckling = "-- DucklingDB only"
)

// TestLogic runs the queries in testdata, each of which is followed by its expected
// result. Those results come from PostgreSQL itself, by way of
//
//	go test ./internal/sql/pgwire -run TestLogic -rewrite -postgres postgres://...
//
// except for queries that start with the comment "-- DucklingDB only". They are about
// things that DucklingDB cannot do or deliberately does in another way. Without
// -postgres, -rewrite stores the results of these only.
func TestLogic(t *testing.T) {
	files, err := filepath.Glob("testdata/*.sql")
	if err != nil || len(files) == 0 {
		t.Fatalf("no tests: %v", err)
	}
	url := *postgres
	if url == "" {
		url = startNode(t, 2<<10)
	}
	for _, file := range files {
		t.Run(filepath.Base(file), func(t *testing.T) {
			conn := connect(t, url)
			data, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			tests := strings.Split(strings.TrimSpace(string(data)), "\n\n")
			for i, test := range tests {
				sql, want, _ := strings.Cut(test+"\n", separator)
				want = strings.TrimSpace(want)
				fromPostgres := !strings.HasPrefix(sql, onlyDuckling)
				if *postgres != "" && !fromPostgres {
					continue
				}
				got := strings.TrimSpace(query(t, conn, sql))
				if *rewrite && fromPostgres == (*postgres != "") {
					tests[i] = sql + separator + got
				} else if got != want {
					t.Errorf("%s\n-- got:\n%s\n-- want:\n%s", sql, got, want)
				}
			}
			if *rewrite {
				if err := os.WriteFile(file, []byte(strings.Join(tests, "\n\n")+"\n"), 0o644); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}
