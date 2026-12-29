package placement

import (
	"context"

	pb "github.com/duchm1606/ducklingdb/internal/proto"
)

func (m *Manager) Publish(ctx context.Context, desc *pb.RangeDescriptor) (done bool, _ error) {
	return m.publish(ctx, desc)
}
