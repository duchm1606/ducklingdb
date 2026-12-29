package server

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/duchm1606/ducklingdb/internal/keys"
	"github.com/duchm1606/ducklingdb/internal/kv/kvserver"
	pb "github.com/duchm1606/ducklingdb/internal/proto"
	"github.com/duchm1606/ducklingdb/internal/rpc"
	"github.com/duchm1606/ducklingdb/internal/storage"
)

const (
	joinRetry   = 200 * time.Millisecond
	joinAttempt = 5 * time.Second
)

// keyIdentity has the NodeIdentity. Whatever else a node stores, it does so later.
var keyIdentity = keys.Local("identity")

// identify returns who the node with this engine is. With an empty engine, it becomes a new
// member of the cluster that the nodes at seeds belong to. If there are no seeds, it founds a
// cluster, and has the only replica of the first range.
func identify(engine storage.Engine, seeds []string, timeout time.Duration) (*pb.NodeIdentity, error) {
	id := &pb.NodeIdentity{}
	data, err := engine.Get(keyIdentity)
	if err == nil {
		return id, proto.Unmarshal(data, id)
	}
	if !errors.Is(err, storage.ErrKeyNotFound) {
		return nil, err
	}
	if empty, err := isEmpty(engine); err != nil {
		return nil, err
	} else if !empty {
		return nil, errors.New("the data directory is not empty, but does not say which node it belongs to; it may be from an older version, which this one cannot read")
	}

	b := engine.NewBatch()
	if len(seeds) == 0 {
		id = &pb.NodeIdentity{NodeId: 1, ClusterId: make([]byte, len(ClusterID{}))}
		rand.Read(id.ClusterId)
		err = kvserver.Bootstrap(b, id.NodeId, id.NodeId)
	} else {
		id, err = join(seeds, timeout)
	}
	if err != nil {
		return nil, err
	}
	if data, err = proto.Marshal(id); err != nil {
		return nil, err
	}
	b.Put(keyIdentity, data)
	return id, b.Commit()
}

func isEmpty(engine storage.Engine) (bool, error) {
	it, err := engine.NewIterator()
	if err != nil {
		return false, err
	}
	defer it.Close()
	return !it.Seek(nil), nil
}

// join asks one seed after the other for an ID until one gives it. That can take a while
// if the whole cluster is just being started.
func join(seeds []string, timeout time.Duration) (*pb.NodeIdentity, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	conns := rpc.NewContext(nil)
	defer conns.Close()
	ask := func(seed string) (*pb.NodeIdentity, error) {
		conn, err := conns.GRPCDialNode(seed)
		if err != nil {
			return nil, err
		}
		ctx, cancel := context.WithTimeout(ctx, joinAttempt)
		defer cancel()
		return pb.NewInternalClient(conn).AllocateNodeID(ctx, &pb.AllocateNodeIDRequest{})
	}
	for attempt := 1; ; attempt++ {
		var errs []error
		for _, seed := range seeds {
			id, err := ask(seed)
			if err == nil {
				return id, nil
			}
			errs = append(errs, fmt.Errorf("%s: %w", seed, err))
		}
		if attempt == 1 {
			log.Printf("no node lets this one join yet, will keep trying for %v: %v", timeout, errors.Join(errs...))
		}
		select {
		case <-time.After(joinRetry):
		case <-ctx.Done():
			return nil, fmt.Errorf("no node let this one join within %v: %w", timeout, errors.Join(errs...))
		}
	}
}
