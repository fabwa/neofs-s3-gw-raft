package neofs

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/nspcc-dev/neofs-sdk-go/client"
	"github.com/nspcc-dev/neofs-sdk-go/netmap"
	"go.uber.org/zap"
)

const epochRefreshInterval = 15 * time.Second

// NetworkEpochSource reads the current network state from a storage peer.
type NetworkEpochSource interface {
	NetworkInfo(context.Context, client.PrmNetworkInfo) (netmap.NetworkInfo, error)
	NetMapSnapshot(context.Context, client.PrmNetMapSnapshot) (netmap.NetMap, error)
}

// EpochPoller implements [EpochGetter] for storage-only gateways.
type EpochPoller struct {
	log   *zap.Logger
	epoch atomic.Uint64
}

// NewEpochPoller starts with the epoch observed during bootstrap.
func NewEpochPoller(log *zap.Logger, epoch uint64) *EpochPoller {
	p := &EpochPoller{log: log.Named("epoch_poller")}
	p.epoch.Store(epoch)
	return p
}

// CurrentEpoch returns the latest observed NeoFS epoch.
func (p *EpochPoller) CurrentEpoch() uint64 {
	return p.epoch.Load()
}

// Run polls the active pool until cancellation. The optional snapshots channel
// lets peer discovery reuse the same response without delaying epoch updates.
func (p *EpochPoller) Run(ctx context.Context, source func() NetworkEpochSource, snapshots chan<- netmap.NetMap) {
	ticker := time.NewTicker(epochRefreshInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			p.refresh(ctx, source(), snapshots)
		}
	}
}

// Only the polling goroutine writes the epoch. Either RPC can advance it
// independently when a peer is lagging or one of the calls fails.
func (p *EpochPoller) refresh(ctx context.Context, src NetworkEpochSource, snapshots chan<- netmap.NetMap) {
	info, err := src.NetworkInfo(ctx, client.PrmNetworkInfo{})
	if err != nil {
		p.log.Warn("failed to read network info", zap.Error(err))
	} else {
		p.advance(info.CurrentEpoch())
	}

	snapshot, err := src.NetMapSnapshot(ctx, client.PrmNetMapSnapshot{})
	if err != nil {
		p.log.Warn("failed to read network map snapshot", zap.Error(err))
		return
	}
	p.advance(snapshot.Epoch())

	// Discovery may still be dialing. The next poll will offer the map again.
	select {
	case snapshots <- snapshot:
	default:
	}
}

func (p *EpochPoller) advance(epoch uint64) {
	if epoch > p.epoch.Load() {
		p.epoch.Store(epoch)
		p.log.Info("epoch update", zap.Uint64("epoch", epoch))
	}
}
