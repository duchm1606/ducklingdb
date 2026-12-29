package kvserver

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"github.com/duchm1606/ducklingdb/internal/raft"
	"github.com/duchm1606/ducklingdb/internal/storage"
	"github.com/duchm1606/ducklingdb/internal/util/hlc"
)

var errPowerLoss = errors.New("the power is out")

// disk remembers every batch written to an engine, and which of them are certain to
// survive a power loss. It must be the engine's only writer.
type disk struct {
	storage.Engine
	mu     sync.Mutex
	writes []func(storage.Batch)
	synced int // so many of the writes
	off    bool
}

func newDisk(t *testing.T, writes []func(storage.Batch)) *disk {
	eng := newTestEngine(t)
	b := eng.NewBatch()
	for _, write := range writes {
		write(b)
	}
	if err := b.Commit(); err != nil {
		t.Fatal(err)
	}
	return &disk{Engine: eng, writes: writes, synced: len(writes)}
}

// powerLoss returns what is on the disk afterwards.
func (d *disk) powerLoss() []func(storage.Batch) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.off = true
	return d.writes[:d.synced+rand.IntN(len(d.writes)-d.synced+1)]
}

func (d *disk) NewBatch() storage.Batch { return &diskBatch{Batch: d.Engine.NewBatch(), disk: d} }

type diskBatch struct {
	storage.Batch
	disk *disk
	ops  []func(storage.Batch)
}

func (b *diskBatch) Put(key, value []byte) {
	b.Batch.Put(key, value)
	b.ops = append(b.ops, func(to storage.Batch) { to.Put(key, value) })
}

func (b *diskBatch) Delete(key []byte) {
	b.Batch.Delete(key)
	b.ops = append(b.ops, func(to storage.Batch) { to.Delete(key) })
}

func (b *diskBatch) Commit() error { return b.commit(true) }

func (b *diskBatch) CommitNoSync() error { return b.commit(false) }

func (b *diskBatch) commit(sync bool) error {
	if sync {
		time.Sleep(time.Duration(rand.IntN(3)) * time.Millisecond) // a chance for the power to fail
	}
	b.disk.mu.Lock()
	defer b.disk.mu.Unlock()
	if b.disk.off {
		return errPowerLoss
	}
	b.disk.writes = append(b.disk.writes, func(to storage.Batch) {
		for _, op := range b.ops {
			op(to)
		}
	})
	if sync {
		b.disk.synced = len(b.disk.writes)
	}
	return b.Batch.CommitNoSync()
}

// Whatever has been acknowledged must be there after the power has failed, be it on one
// node or on all of them at once.
func TestPowerLossLosesNothingAcknowledged(t *testing.T) {
	tr := newGatedTransport()
	peers := []uint64{1, 2, 3}
	disks := make(map[uint64]*disk)
	boot := func(id uint64, writes []func(storage.Batch)) {
		d := newDisk(t, writes)
		log := raft.NewLSMLogStorage(d)
		r := NewReplica(id, raft.NewRawNode(id, peers, log), log, d, hlc.NewClock(hlc.SystemWallClock(), 500*time.Millisecond), tr.send)
		tr.mu.Lock()
		tr.replicas[id] = r
		tr.mu.Unlock()
		disks[id] = d
		r.Start()
		t.Cleanup(r.Stop)
	}
	for _, id := range peers {
		boot(id, nil)
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	// call sends a batch until it is answered.
	call := func(req *pb.BatchRequest) *pb.BatchResponse {
		for ctx.Err() == nil {
			if leader := currentLeader(tr); leader != nil {
				attempt, cancel := context.WithTimeout(ctx, time.Second)
				resp, err := leader.Send(attempt, req)
				cancel()
				if err == nil {
					return resp
				}
			}
			time.Sleep(5 * time.Millisecond)
		}
		return nil
	}

	const writers = 4
	var acknowledged [writers]int
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := range writers {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				n := acknowledged[w] + 1
				call(&pb.BatchRequest{Requests: []*pb.RequestUnion{put(fmt.Sprintf("%d/%06d", w, n), "v")}})
				acknowledged[w] = n
			}
		})
	}
	for round := range 12 {
		waitForLeader(t, tr, 10*time.Second)
		time.Sleep(time.Duration(50+rand.IntN(200)) * time.Millisecond)
		victims := peers
		if round%3 > 0 {
			victims = peers[round%3 : round%3+1]
		}
		left := make(map[uint64][]func(storage.Batch))
		for _, id := range victims {
			left[id] = disks[id].powerLoss()
		}
		for _, id := range victims {
			tr.mu.RLock()
			r := tr.replicas[id]
			tr.mu.RUnlock()
			r.Stop()
			boot(id, left[id])
		}
	}
	close(stop)
	wg.Wait()

	for w, count := range acknowledged {
		resp := call(&pb.BatchRequest{Requests: []*pb.RequestUnion{{Value: &pb.RequestUnion_Scan{
			Scan: &pb.ScanRequest{StartKey: fmt.Appendf(nil, "%d/", w), EndKey: fmt.Appendf(nil, "%d0", w)}}}}})
		if resp == nil || resp.Error != nil {
			t.Fatalf("scan: %v", resp)
		}
		if got := len(resp.Responses[0].GetScan().Rows); got != count || count == 0 {
			t.Errorf("writer %d: %d rows, want the %d that were acknowledged", w, got, count)
		}
	}
	t.Logf("%v writes acknowledged", acknowledged)
}
