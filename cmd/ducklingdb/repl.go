package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"strings"
	"unicode/utf8"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/duchm1606/ducklingdb/internal/server"
)

// runRepl reads statements from the terminal and sends them to a node, in the same way
// as psql. It is there for those who do not have psql.
func runRepl(args []string) {
	fs := flag.NewFlagSet("repl", flag.ExitOnError)
	dataDir := fs.String("data", "", "data directory of a database that no node is serving; it is served for as long as the REPL runs")
	addr := fs.String("addr", "", "comma-separated SQL addresses of nodes; the first one that answers is used")
	fs.Parse(args)

	if (*addr == "") == (*dataDir == "") {
		log.Fatal("either --addr or --data is required")
	}
	addrs := *addr
	if *dataDir != "" {
		log.SetOutput(io.Discard)
		n, err := server.NewNode(server.NodeConfig{Addr: "127.0.0.1:0", SQLAddr: "127.0.0.1:0", DataDir: *dataDir})
		if err != nil {
			fmt.Fprintln(os.Stderr, "error:", err)
			os.Exit(1)
		}
		n.Start()
		defer n.Stop()
		addrs = n.SQLAddr()
	}
	if err := repl(context.Background(), addrs, os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
	}
}

// repl runs the statements in input, each of which ends with a semicolon at the end of
// a line.
func repl(ctx context.Context, addrs string, input io.Reader, output io.Writer) error {
	conn, err := pgconn.Connect(ctx, "postgres://ducklingdb@"+strings.Join(parseAddrs(addrs), ",")+"/ducklingdb?sslmode=disable")
	if err != nil {
		return err
	}
	defer conn.Close(ctx)

	in := bufio.NewReader(input)
	var statement strings.Builder
	for {
		if statement.Len() == 0 {
			fmt.Fprint(output, "duck> ")
		} else {
			fmt.Fprint(output, "   -> ")
		}
		line, readErr := in.ReadString('\n')
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			return readErr
		}
		trimmed := strings.TrimSpace(line)
		if statement.Len() == 0 && (trimmed == `\q` || trimmed == `\quit`) {
			return nil
		}
		if statement.Len() > 0 || trimmed != "" {
			statement.WriteString(line)
		}
		if statement.Len() > 0 && (strings.HasSuffix(trimmed, ";") || readErr != nil) {
			results, err := conn.Exec(ctx, statement.String()).ReadAll()
			statement.Reset()
			for _, res := range results {
				printResult(output, res)
			}
			var sqlErr *pgconn.PgError
			if errors.As(err, &sqlErr) {
				fmt.Fprintf(output, "ERROR: %s (%s)\n", sqlErr.Message, sqlErr.Code)
			} else if err != nil {
				return err
			}
		}
		if readErr != nil {
			fmt.Fprintln(output)
			return nil
		}
	}
}

// printResult renders a result as a table if it has columns.
func printResult(w io.Writer, res *pgconn.Result) {
	if res.Err != nil {
		return
	}
	if len(res.FieldDescriptions) == 0 {
		fmt.Fprintln(w, res.CommandTag)
		return
	}
	header := make([]string, len(res.FieldDescriptions))
	for i, f := range res.FieldDescriptions {
		header[i] = f.Name
	}
	rows := [][]string{header}
	for _, values := range res.Rows {
		row := make([]string, len(values))
		for i, v := range values {
			if row[i] = string(v); v == nil {
				row[i] = "NULL"
			}
		}
		rows = append(rows, row)
	}
	widths := make([]int, len(header))
	for _, row := range rows {
		for i, v := range row {
			widths[i] = max(widths[i], utf8.RuneCountInString(v))
		}
	}
	for i, row := range rows {
		for j, v := range row {
			if j > 0 {
				fmt.Fprint(w, "|")
			}
			fmt.Fprintf(w, " %-*s ", widths[j], v)
		}
		fmt.Fprintln(w)
		if i == 0 {
			lines := make([]string, len(widths))
			for j, width := range widths {
				lines[j] = strings.Repeat("-", width+2)
			}
			fmt.Fprintln(w, strings.Join(lines, "+"))
		}
	}
	if len(res.Rows) == 1 {
		fmt.Fprintln(w, "(1 row)")
	} else {
		fmt.Fprintf(w, "(%d rows)\n", len(res.Rows))
	}
}
