// Package placement looks after the ranges that a node leads: it enters them into the
// index where routers look them up, and splits those that have grown too large.
//
// It does everything through the same means as any client, transactions on the index and
// commands to the range. So it does not matter if it stops anywhere, or if two nodes do
// the same work because they both think they lead a range.
package placement

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strconv"
	"time"

	"github.com/duchm1606/ducklingdb/internal/keys"
	"github.com/duchm1606/ducklingdb/internal/kv/kvserver"
	"github.com/duchm1606/ducklingdb/internal/kv/txncoord"
	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"google.golang.org/protobuf/proto"
)

const (
	interval = 100 * time.Millisecond
	// timeout bounds each piece of work, so that a range in trouble does not hold up others.
	timeout = 5 * time.Second
)

type Config struct {
	Store *kvserver.Store
	DB    *txncoord.DB
	// AnnounceFirst makes the descriptor of the first range known to all nodes, if it is not
	// yet. It is how they find the index.
	AnnounceFirst func(*pb.RangeDescriptor)
	// MaxRangeBytes is the size from which on a range is split. 0 stands for 64 MiB.
	MaxRangeBytes int64
}

// Manager does the work for one node.
type Manager struct {
	Config
	ranges map[int64]*progress
}

// progress is what has been done for a range since this node leads it.
type progress struct {
	term      uint64
	published int64 // generation of the descriptor in the index
	measured  int64 // what Written said when the range was found to be small enough, or -1
}

func New(cfg Config) *Manager {
	if cfg.MaxRangeBytes == 0 {
		cfg.MaxRangeBytes = 64 << 20
	}
	return &Manager{Config: cfg, ranges: make(map[int64]*progress)}
}

// Run works until ctx ends.
func (m *Manager) Run(ctx context.Context) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		for _, r := range m.Store.Replicas() {
			id := r.Descriptor().RangeId
			term := r.LeaderTerm()
			if term == 0 {
				delete(m.ranges, id)
				continue
			}
			p := m.ranges[id]
			if p == nil || p.term != term {
				p = &progress{term: term, measured: -1}
				m.ranges[id] = p
			}
			err := m.tend(ctx, r, p)
			if errors.Is(err, txncoord.ErrClosed) {
				return
			}
			if err != nil && ctx.Err() == nil {
				log.Printf("range %d: %v", id, err)
			}
		}
	}
}

// tend does what is due for one range.
func (m *Manager) tend(ctx context.Context, r *kvserver.Replica, p *progress) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	desc := r.Descriptor()
	if len(desc.StartKey) == 0 {
		m.AnnounceFirst(desc)
	}
	if desc.Generation != p.published {
		done, err := m.publish(ctx, desc)
		if err != nil {
			return fmt.Errorf("could not enter it into the index: %w", err)
		}
		if done {
			p.published = desc.Generation
		}
	}

	// A look at the size means to read everything, so wait until it can have changed much.
	written := r.Written()
	if p.measured >= 0 && written-p.measured < m.MaxRangeBytes/4 {
		return nil
	}
	key, err := r.SplitKey(m.MaxRangeBytes)
	if err != nil {
		return err
	}
	if key == nil {
		p.measured = written
		return nil
	}
	id, err := m.newRangeID(ctx)
	if err != nil {
		return fmt.Errorf("could not get an ID for a new range: %w", err)
	}
	if err := r.Split(ctx, key, id); err != nil {
		return fmt.Errorf("could not split it at %q: %w", key, err)
	}
	// Until the new range is in the index, only those find it who ask for the old one.
	if created := m.Store.Replica(id); created != nil {
		_, err = m.publish(ctx, r.Descriptor(), created.Descriptor())
	}
	return err
}

// publish enters descriptors into the index, unless there are newer ones.
//
// An entry is found by the end of its range. After a split the old range has a new end,
// and the entry it had becomes that of the new range. To not leave a gap between the two,
// the new range waits for the one before it: done is false if that is still missing.
func (m *Manager) publish(ctx context.Context, descs ...*pb.RangeDescriptor) (done bool, _ error) {
	err := m.DB.Run(ctx, pb.Isolation_SERIALIZABLE, func(ctx context.Context, t *txncoord.Txn) error {
		done = true
		for _, desc := range descs {
			ok, err := publish(ctx, t, desc)
			if err != nil {
				return err
			}
			done = done && ok
		}
		return nil
	})
	return done && err == nil, err
}

func publish(ctx context.Context, t *txncoord.Txn, desc *pb.RangeDescriptor) (done bool, _ error) {
	if len(desc.StartKey) > 0 {
		if before, err := t.Get(ctx, keys.RangeIndex(desc.StartKey)); err != nil || before == nil {
			return false, err
		}
	}
	key := keys.RangeIndex(desc.EndKey)
	if old, err := t.Get(ctx, key); err != nil {
		return false, err
	} else if old != nil {
		have := &pb.RangeDescriptor{}
		if err := proto.Unmarshal(old, have); err != nil {
			return false, err
		}
		if have.Generation >= desc.Generation {
			return true, nil
		}
	}
	data, err := proto.Marshal(desc)
	if err != nil {
		return false, err
	}
	return true, t.Put(ctx, key, data)
}

// newRangeID returns an ID that no range has had. The first range has ID 1.
func (m *Manager) newRangeID(ctx context.Context) (id int64, _ error) {
	err := m.DB.Run(ctx, pb.Isolation_SERIALIZABLE, func(ctx context.Context, t *txncoord.Txn) error {
		id = 1
		last, err := t.Get(ctx, []byte(keys.LastRangeID))
		if err != nil {
			return err
		}
		if last != nil {
			if id, err = strconv.ParseInt(string(last), 10, 64); err != nil {
				return err
			}
		}
		id++
		return t.Put(ctx, []byte(keys.LastRangeID), strconv.AppendInt(nil, id, 10))
	})
	return id, err
}
