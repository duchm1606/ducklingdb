// Package pgwire lets PostgreSQL clients such as psql talk to a node. It implements
// version 3 of the PostgreSQL protocol, as far as simple queries need it.
//
// There is neither encryption nor authentication, just as between the nodes. Whoever
// can reach the address has full access.
package pgwire

import (
	"context"
	"errors"
	"log"
	"math/rand/v2"
	"net"
	"sync"

	"github.com/duchm1606/ducklingdb/internal/kv/txncoord"
)

// Server serves the clients that connect to a listener.
type Server struct {
	db       *txncoord.DB
	listener net.Listener
	ctx      context.Context // ends when the server is closed
	cancel   context.CancelFunc
	conns    sync.WaitGroup

	mu     sync.Mutex
	byKey  map[cancelKey]*conn
	closed bool
}

// cancelKey is what a client needs to know to cancel a query of a connection.
type cancelKey struct{ id, secret uint32 }

// Serve starts to accept clients from listener in the background.
func Serve(listener net.Listener, db *txncoord.DB) *Server {
	s := &Server{db: db, listener: listener, byKey: make(map[cancelKey]*conn)}
	s.ctx, s.cancel = context.WithCancel(context.Background())
	s.conns.Add(1)
	go func() {
		defer s.conns.Done()
		s.accept()
	}()
	return s
}

func (s *Server) Addr() net.Addr { return s.listener.Addr() }

// Close disconnects all clients, undoes their open transactions and waits until that is
// done.
func (s *Server) Close() {
	s.cancel()
	s.listener.Close()
	s.mu.Lock()
	s.closed = true
	for _, c := range s.byKey {
		c.net.Close()
	}
	s.mu.Unlock()
	s.conns.Wait()
}

func (s *Server) accept() {
	for {
		nc, err := s.listener.Accept()
		if errors.Is(err, net.ErrClosed) {
			return
		}
		if err != nil {
			log.Printf("[pgwire] accept: %v", err)
			continue
		}
		c := s.register(nc)
		if c == nil {
			nc.Close()
			return
		}
		go func() {
			defer s.conns.Done()
			defer s.unregister(c)
			c.serve()
		}()
	}
}

// register returns a connection for nc, or nil if the server has been closed.
func (s *Server) register(nc net.Conn) *conn {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	c := newConn(s, nc)
	for {
		c.key = cancelKey{rand.Uint32N(1 << 31), rand.Uint32()}
		if _, ok := s.byKey[c.key]; !ok {
			break
		}
	}
	s.byKey[c.key] = c
	s.conns.Add(1)
	return c
}

func (s *Server) unregister(c *conn) {
	c.net.Close()
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.byKey, c.key)
}

// cancelQuery cancels the query that the connection with the given key is running.
func (s *Server) cancelQuery(key cancelKey) {
	s.mu.Lock()
	c := s.byKey[key]
	s.mu.Unlock()
	if c != nil {
		c.cancelQuery()
	}
}
