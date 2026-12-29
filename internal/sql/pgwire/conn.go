package pgwire

import (
	"bufio"
	"context"
	"encoding/binary"
	"io"
	"log"
	"net"
	"runtime/debug"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/duchm1606/ducklingdb/internal/sql"
	"github.com/duchm1606/ducklingdb/internal/sql/exec"
	"github.com/duchm1606/ducklingdb/internal/sql/sem"
	"github.com/duchm1606/ducklingdb/internal/sql/sqlerr"
)

// Codes that take the place of a protocol version in the first message of a client.
const (
	protocolVersion3 = 3 << 16
	cancelRequest    = 1234<<16 | 5678
	sslRequest       = 1234<<16 | 5679
	gssEncRequest    = 1234<<16 | 5680
)

const (
	maxStartupSize = 10_000
	maxMessageSize = 16 << 20
)

// conn is one client's connection.
type conn struct {
	server  *Server
	net     net.Conn
	in      *bufio.Reader
	out     writer
	key     cancelKey
	session *sql.Session

	mu     sync.Mutex
	cancel context.CancelFunc // cancels the query being run; nil if there is none
}

func newConn(s *Server, nc net.Conn) *conn {
	return &conn{server: s, net: nc, in: bufio.NewReader(nc), out: writer{w: bufio.NewWriter(nc)}, session: sql.NewSession(s.db)}
}

func (c *conn) cancelQuery() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cancel != nil {
		c.cancel()
	}
}

// serve talks to the client until one of the two hangs up.
func (c *conn) serve() {
	defer c.session.Close()
	err := c.startup()
	for err == nil {
		err = c.handleMessage()
	}
	if sqlerr.CodeOf(err) != "" { // otherwise the connection is gone
		c.out.error("FATAL", err)
		_ = c.out.flush()
	}
}

// readBody reads the length of a message and then the message.
func (c *conn) readBody(limit uint32) ([]byte, error) {
	var size uint32
	if err := binary.Read(c.in, binary.BigEndian, &size); err != nil {
		return nil, err
	}
	if size < 4 || size-4 > limit {
		return nil, sqlerr.New(sqlerr.ProtocolViolation, "invalid message length %d; the limit is %d", size, limit)
	}
	body := make([]byte, size-4)
	_, err := io.ReadFull(c.in, body)
	return body, err
}

// startup performs the exchange of messages that precedes the first query. It returns
// io.EOF if there will be none.
func (c *conn) startup() error {
	for {
		body, err := c.readBody(maxStartupSize)
		if err != nil {
			return err
		}
		if len(body) < 4 {
			return sqlerr.New(sqlerr.ProtocolViolation, "invalid startup message")
		}
		code, body := binary.BigEndian.Uint32(body), body[4:]
		switch code {
		case sslRequest, gssEncRequest:
			if _, err := c.net.Write([]byte{'N'}); err != nil { // no; the client may go on without
				return err
			}
			continue
		case cancelRequest:
			if len(body) == 8 {
				c.server.cancelQuery(cancelKey{binary.BigEndian.Uint32(body), binary.BigEndian.Uint32(body[4:])})
			}
			return io.EOF
		case protocolVersion3:
		default:
			return sqlerr.New(sqlerr.NotSupported, "protocol version %d.%d is not supported, only 3.0", code>>16, code&0xffff)
		}

		params := strings.Split(string(body), "\x00") // name, value, name, value, ...
		for i := 0; i+1 < len(params) && params[i] != ""; i += 2 {
			if encoding := strings.ToUpper(strings.Trim(params[i+1], "'")); params[i] == "client_encoding" && encoding != "UTF8" && encoding != "UTF-8" {
				return sqlerr.New(sqlerr.NotSupported, "client_encoding %s is not supported, only UTF8", params[i+1])
			}
		}
		c.out.begin('R') // authentication
		c.out.int32(0)   // is not needed
		c.out.end()
		for _, p := range [][2]string{
			{"server_version", "13.0 (DucklingDB)"}, // the PostgreSQL version clients should expect
			{"server_encoding", "UTF8"},
			{"client_encoding", "UTF8"},
			{"DateStyle", "ISO, MDY"},
			{"integer_datetimes", "on"},
			{"standard_conforming_strings", "on"},
		} {
			c.out.begin('S')
			c.out.string(p[0])
			c.out.string(p[1])
			c.out.end()
		}
		c.out.begin('K')
		c.out.int32(int32(c.key.id))
		c.out.int32(int32(c.key.secret))
		c.out.end()
		return c.ready()
	}
}

// ready tells the client that it may send the next query.
func (c *conn) ready() error {
	c.out.begin('Z')
	c.out.byte(byte(c.session.State()))
	c.out.end()
	return c.out.flush()
}

func (c *conn) handleMessage() error {
	kind, err := c.in.ReadByte()
	if err != nil {
		return err
	}
	body, err := c.readBody(maxMessageSize)
	if err != nil {
		return err
	}
	switch kind {
	case 'Q':
		if len(body) == 0 || body[len(body)-1] != 0 {
			return sqlerr.New(sqlerr.ProtocolViolation, "invalid query message")
		}
		c.query(string(body[:len(body)-1]))
		return c.ready()
	case 'X':
		return io.EOF
	case 'P', 'B', 'D', 'E', 'C', 'H':
		// The first message of the extended protocol. The client expects that after an
		// error everything up to the next Sync is ignored.
		c.out.error("ERROR", sqlerr.Unsupported("the extended query protocol, which is needed for prepared statements and parameters,"))
		if err := c.out.flush(); err != nil {
			return err
		}
		for kind != 'S' {
			if kind, err = c.in.ReadByte(); err != nil {
				return err
			}
			if _, err = c.readBody(maxMessageSize); err != nil {
				return err
			}
		}
		return c.ready()
	case 'S':
		return c.ready()
	default:
		return sqlerr.New(sqlerr.ProtocolViolation, "unexpected message %q", kind)
	}
}

// query runs a query and sends its results.
func (c *conn) query(query string) {
	results, err := c.execute(query)
	for _, res := range results {
		if res.Columns != nil {
			c.out.rowDescription(res.Columns)
			for _, row := range res.Rows {
				c.out.dataRow(row)
			}
		}
		c.out.begin('C')
		c.out.string(res.Tag)
		c.out.end()
	}
	if err != nil {
		c.out.error("ERROR", err)
	} else if len(results) == 0 {
		c.out.begin('I') // the query was empty
		c.out.end()
	}
}

func (c *conn) execute(query string) (_ []*exec.Result, err error) {
	if !utf8.ValidString(query) {
		return nil, sqlerr.New(sqlerr.InvalidEncoding, "invalid byte sequence for encoding \"UTF8\"")
	}
	ctx, cancel := context.WithCancel(c.server.ctx)
	defer cancel()
	c.mu.Lock()
	c.cancel = cancel
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		c.cancel = nil
		c.mu.Unlock()
		// A bug in the evaluation of one query should not take the node down.
		if r := recover(); r != nil {
			log.Printf("[pgwire] panic in %q: %v\n%s", query, r, debug.Stack())
			c.session.Close()
			err = sqlerr.New(sqlerr.Internal, "internal error: %v", r)
		}
	}()
	return c.session.Execute(ctx, query)
}

// PostgreSQL's OID and size for each type.
var pgTypes = map[sem.Type]struct {
	oid  int32
	size int16
}{
	sem.Bool:  {16, 1},
	sem.Int:   {20, 8},
	sem.Text:  {25, -1},
	sem.Float: {701, 8},
}

// writer composes messages. An error sticks until flush returns it.
type writer struct {
	w   *bufio.Writer
	buf []byte // the message being composed
}

func (w *writer) begin(kind byte) { w.buf = append(w.buf[:0], kind, 0, 0, 0, 0) }
func (w *writer) byte(b byte)     { w.buf = append(w.buf, b) }
func (w *writer) int16(n int16)   { w.buf = binary.BigEndian.AppendUint16(w.buf, uint16(n)) }
func (w *writer) int32(n int32)   { w.buf = binary.BigEndian.AppendUint32(w.buf, uint32(n)) }
func (w *writer) string(s string) { w.buf = append(append(w.buf, s...), 0) }

func (w *writer) end() {
	binary.BigEndian.PutUint32(w.buf[1:], uint32(len(w.buf)-1))
	_, _ = w.w.Write(w.buf)
}

func (w *writer) flush() error { return w.w.Flush() }

func (w *writer) rowDescription(columns []exec.Column) {
	w.begin('T')
	w.int16(int16(len(columns)))
	for _, col := range columns {
		w.string(col.Name)
		w.int32(0) // no table
		w.int16(0) // and no column of it
		w.int32(pgTypes[col.Type].oid)
		w.int16(pgTypes[col.Type].size)
		w.int32(-1) // no type modifier
		w.int16(0)  // text format
	}
	w.end()
}

func (w *writer) dataRow(row sem.Row) {
	w.begin('D')
	w.int16(int16(len(row)))
	for _, d := range row {
		if d == nil {
			w.int32(-1)
			continue
		}
		text := sem.Format(d)
		w.int32(int32(len(text)))
		w.buf = append(w.buf, text...)
	}
	w.end()
}

func (w *writer) error(severity string, err error) {
	w.begin('E')
	for _, field := range []string{"S" + severity, "V" + severity, "C" + string(sqlerr.CodeOf(err)), "M" + err.Error()} {
		w.string(field)
	}
	w.byte(0)
	w.end()
}
