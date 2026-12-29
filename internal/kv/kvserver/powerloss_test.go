package kvserver_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/duchm1606/ducklingdb/internal/kv/kvtest"
	"github.com/duchm1606/ducklingdb/internal/kv/placement"
	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"github.com/duchm1606/ducklingdb/internal/storage"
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
	t.Helper()
	eng := newEngine(t)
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
// node or on all of them at once, and no matter what ranges it has been divided into.
func TestPowerLossLosesNothingAcknowledged(t *testing.T) {
	disks := make(map[int32]*disk)
	c := kvtest.New(t, kvtest.Options{
		Nodes:     3,
		Placement: &placement.Config{MaxRangeBytes: 16 << 10},
		Engine: func(node int32) storage.Engine {
			disks[node] = newDisk(t, nil)
			return disks[node]
		},
	})

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	// call sends a batch until it is answered.
	call := func(req *pb.BatchRequest) *pb.BatchResponse {
		for ctx.Err() == nil {
			attempt, cancel := context.WithTimeout(ctx, time.Second)
			resp, err := c.Node(rand.Int32N(3)+1).Batch(attempt, req)
			cancel()
			if err == nil {
				return resp
			}
			time.Sleep(5 * time.Millisecond)
		}
		return nil
	}

	const writers = 4
	var acknowledged [writers]int
	var total atomic.Int64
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
				if resp := call(&pb.BatchRequest{Requests: []*pb.RequestUnion{put(fmt.Sprintf("%d/%06d", w, n), "v")}}); resp == nil || resp.Error != nil {
					t.Errorf("put: %v", resp)
					return
				}
				acknowledged[w] = n
				total.Add(1)
			}
		})
	}
	for round := range 12 {
		target := total.Load() + 50 + rand.Int64N(100)
		kvtest.Eventually(t, "progress", func() error {
			if n := total.Load(); n < target {
				return fmt.Errorf("%d writes so far, want %d", n, target)
			}
			return nil
		})
		victims := []int32{1, 2, 3}
		if round%3 > 0 {
			victims = victims[round%3 : round%3+1]
		}
		left := make(map[int32][]func(storage.Batch))
		for _, id := range victims {
			left[id] = disks[id].powerLoss()
		}
		for _, id := range victims {
			c.Stop(id)
			disks[id] = newDisk(t, left[id])
			c.Start(id, disks[id])
		}
	}
	close(stop)
	wg.Wait()

	for w, count := range acknowledged {
		got := 0
		for from := fmt.Sprintf("%d/", w); from != ""; {
			resp := call(&pb.BatchRequest{Requests: []*pb.RequestUnion{scan(from, fmt.Sprintf("%d0", w))}})
			if resp == nil || resp.Error != nil {
				t.Fatalf("scan: %v", resp)
			}
			part := resp.Responses[0].GetScan()
			got += len(part.Rows)
			from = string(part.ResumeKey)
		}
		if got != count || count == 0 {
			t.Errorf("writer %d: %d rows, want the %d that were acknowledged", w, got, count)
		}
	}
	ranges := len(c.Node(1).Store.Replicas())
	if ranges < 2 {
		t.Error("the range was never split")
	}
	t.Logf("%v writes acknowledged, on %d ranges", acknowledged, ranges)
}
