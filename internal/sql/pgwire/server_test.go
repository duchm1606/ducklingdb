package pgwire_test

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

func mustQuery(t *testing.T, conn *pgconn.PgConn, sql, want string) {
	t.Helper()
	if got := strings.TrimSpace(query(t, conn, sql)); got != want {
		t.Fatalf("%s\n-- got:\n%s\n-- want:\n%s", sql, got, want)
	}
}

func TestPsql(t *testing.T) {
	psql, err := exec.LookPath("psql")
	if err != nil {
		t.Skip("psql is not installed")
	}
	cmd := exec.Command(psql, startNode(t, 2<<10), "--no-psqlrc", "--no-align", "--echo-errors")
	cmd.Stdin = strings.NewReader(`
CREATE TABLE users (id INT PRIMARY KEY, name TEXT, email TEXT);
INSERT INTO users VALUES (1, 'alice', 'alice@example.com');
SELECT * FROM users WHERE id = 1;
BEGIN;
INSERT INTO users VALUES (2, 'bob', NULL);
INSERT INTO users VALUES (3, 'carol', NULL);
COMMIT;
SELECT name FROM users WHERE id > 0 ORDER BY name LIMIT 10;
SELECT * FROM nosuch;
`)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	want := `CREATE TABLE
INSERT 0 1
id|name|email
1|alice|alice@example.com
(1 row)
BEGIN
INSERT 0 1
INSERT 0 1
COMMIT
name
alice
bob
carol
(3 rows)
ERROR:  relation "nosuch" does not exist
STATEMENT:  SELECT * FROM nosuch;
`
	if string(out) != want {
		t.Errorf("got:\n%s\nwant:\n%s", out, want)
	}
}

func TestColumnTypes(t *testing.T) {
	conn := connect(t, startNode(t, 2<<10))
	res, err := conn.Exec(context.Background(), "SELECT 1, 'x', 1.5, true, NULL").ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	var oids []uint32
	for _, f := range res[0].FieldDescriptions {
		oids = append(oids, f.DataTypeOID)
	}
	if got, want := fmt.Sprint(oids), "[20 25 701 16 25]"; got != want { // as in PostgreSQL's pg_type
		t.Errorf("types %s, want %s", got, want)
	}
}

// Statements that read what they write have to be isolated from each other without any
// help from the client.
func TestConcurrentUpdatesAddUp(t *testing.T) {
	url := startNode(t, 2<<10)
	conn := connect(t, url)
	mustQuery(t, conn, "CREATE TABLE c (id INT PRIMARY KEY, n INT); INSERT INTO c VALUES (1, 0)", "CREATE TABLE\nINSERT 0 1")
	const clients, updates = 8, 25
	var wg sync.WaitGroup
	for range clients {
		conn := connect(t, url)
		wg.Go(func() {
			for range updates {
				if got := query(t, conn, "UPDATE c SET n = n + 1 WHERE id = 1"); got != "UPDATE 1\n" {
					t.Errorf("update: %s", got)
				}
			}
		})
	}
	wg.Wait()
	mustQuery(t, conn, "SELECT n FROM c", fmt.Sprintf("n\n%d\nSELECT 1", clients*updates))
}

// A transaction that the client controls is not repeated behind its back.
func TestConflictIsReportedInExplicitTransaction(t *testing.T) {
	url := startNode(t, 2<<10)
	a, b := connect(t, url), connect(t, url)
	mustQuery(t, a, "CREATE TABLE c (id INT PRIMARY KEY, n INT); INSERT INTO c VALUES (1, 0)", "CREATE TABLE\nINSERT 0 1")
	mustQuery(t, a, "BEGIN; SELECT n FROM c", "BEGIN\nn\n0\nSELECT 1")
	mustQuery(t, b, "UPDATE c SET n = 5", "UPDATE 1")
	mustQuery(t, a, "UPDATE c SET n = 0 + 1", "ERROR 40001")
	if a.TxStatus() != 'E' {
		t.Errorf("status %c after an error in a transaction, want E", a.TxStatus())
	}
	mustQuery(t, a, "SELECT 1", "ERROR 25P02")
	mustQuery(t, a, "COMMIT", "ROLLBACK")
	if a.TxStatus() != 'I' {
		t.Errorf("status %c after the end of the transaction, want I", a.TxStatus())
	}
	mustQuery(t, a, "SELECT n FROM c", "n\n5\nSELECT 1")
}

// A client that goes away must not leave its locks behind.
func TestDisconnectUndoesTransaction(t *testing.T) {
	url := startNode(t, 2<<10)
	a, b := connect(t, url), connect(t, url)
	mustQuery(t, a, "CREATE TABLE c (id INT PRIMARY KEY)", "CREATE TABLE")
	mustQuery(t, a, "BEGIN; INSERT INTO c VALUES (1)", "BEGIN\nINSERT 0 1")
	a.Conn().Close()
	mustQuery(t, b, "INSERT INTO c VALUES (1)", "INSERT 0 1")
}

func TestCancel(t *testing.T) {
	url := startNode(t, 2<<10)
	a, b := connect(t, url), connect(t, url)
	mustQuery(t, a, "CREATE TABLE c (id INT PRIMARY KEY)", "CREATE TABLE")
	mustQuery(t, a, "BEGIN; INSERT INTO c VALUES (1)", "BEGIN\nINSERT 0 1")
	time.AfterFunc(300*time.Millisecond, func() {
		if err := b.CancelRequest(context.Background()); err != nil {
			t.Error(err)
		}
	})
	mustQuery(t, b, "INSERT INTO c VALUES (1)", "ERROR 57014") // waits for a until canceled
	mustQuery(t, b, "SELECT 1 AS x", "x\n1\nSELECT 1")
	mustQuery(t, a, "COMMIT", "COMMIT")
}

// Most drivers use the extended protocol by default. They should at least be told why
// they cannot, and stay connected.
func TestExtendedProtocolIsRefused(t *testing.T) {
	conn := connect(t, startNode(t, 2<<10))
	err := conn.ExecParams(context.Background(), "SELECT $1", [][]byte{[]byte("1")}, nil, nil, nil).Read().Err
	var sqlErr *pgconn.PgError
	if !errors.As(err, &sqlErr) || sqlErr.Code != "0A000" {
		t.Fatalf("got %v, want code 0A000", err)
	}
	mustQuery(t, conn, "SELECT 1 AS x", "x\n1\nSELECT 1")
}

// Neither long nor deeply nested statements may bring the node down.
func TestHugeStatements(t *testing.T) {
	conn := connect(t, startNode(t, 64<<10))
	mustQuery(t, conn, "CREATE TABLE c (id INT PRIMARY KEY, v TEXT)", "CREATE TABLE")
	values := make([]string, 20_000)
	for i := range values {
		values[i] = fmt.Sprintf("(%d, 'row %d')", i, i)
	}
	mustQuery(t, conn, "INSERT INTO c VALUES "+strings.Join(values, ","), "INSERT 0 20000")
	mustQuery(t, conn, "SELECT count(*), min(id), max(id) FROM c", "count | min | max\n20000 | 0 | 19999\nSELECT 1")
	mustQuery(t, conn, "INSERT INTO c VALUES (-1, '"+strings.Repeat("x", 5<<20)+"')", "INSERT 0 1")
	mustQuery(t, conn, "SELECT length(v) FROM c WHERE id = -1", "length\n5242880\nSELECT 1")
	mustQuery(t, conn, "DELETE FROM c", "DELETE 20001")
	mustQuery(t, conn, "SELECT 1"+strings.Repeat("+1", 5<<20), "ERROR 54001")
	mustQuery(t, conn, "SELECT "+strings.Repeat("(", 5<<20)+"1"+strings.Repeat(")", 5<<20), "ERROR 54001")
}
