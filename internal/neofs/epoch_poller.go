package neofs

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/nspcc-dev/neofs-sdk-go/client"
	"github.com/nspcc-dev/neofs-sdk-go/netmap"
	"go.uber.org/zap"
)

// DefaultEpochRefreshInterval is the default polling interval for [EpochPoller].
const DefaultEpochRefreshInterval = 15 * time.Second

// NetworkEpochSource reads network info and netmap snapshots via NeoFS gRPC.
type NetworkEpochSource interface {
	NetworkInfo(context.Context, client.PrmNetworkInfo) (netmap.NetworkInfo, error)
	NetMapSnapshot(context.Context, client.PrmNetMapSnapshot) (netmap.NetMap, error)
}

// EpochPoller implements [EpochGetter] without Neo RPC or chain access by
// polling NeoFS storage nodes via NetworkInfo and NetMapSnapshot.
type EpochPoller struct {
	log      *zap.Logger
	source   func() NetworkEpochSource
	interval time.Duration

	epoch         atomic.Uint64
	netmapVersion atomic.Uint64
	netmapChanged chan struct{}
}

// NewEpochPoller constructs an [EpochPoller] that reads epochs from source at
// the given interval. If interval <= 0, [DefaultEpochRefreshInterval] is used.
func NewEpochPoller(source func() NetworkEpochSource, log *zap.Logger, interval time.Duration) *EpochPoller {
	if log == nil {
		log = zap.NewNop()
	}
	if interval <= 0 {
		interval = DefaultEpochRefreshInterval
	}

	return &EpochPoller{
		log:      log.With(zap.String("service", "epoch_poller")),
		source:   source,
		interval: interval,
	}
}

// Seed updates the tracked epoch monotonically without waiting for a poll tick.
func (p *EpochPoller) Seed(epoch uint64) {
	p.updateEpoch(epoch)
}

// WatchNetmap enables network map version tracking starting from version.
// It must be called before [EpochPoller.Start].
func (p *EpochPoller) WatchNetmap(version uint64) <-chan struct{} {
	p.netmapVersion.Store(version)
	p.netmapChanged = make(chan struct{}, 1)

	return p.netmapChanged
}

// CurrentEpoch returns the latest observed NeoFS epoch.
//
// CurrentEpoch implements [EpochGetter].
func (p *EpochPoller) CurrentEpoch() uint64 {
	return p.epoch.Load()
}

// Refresh queries NetworkInfo and NetMapSnapshot once and updates the epoch
// (and network map version when watching) monotonically.
func (p *EpochPoller) Refresh(ctx context.Context) error {
	src := p.source()
	if src == nil {
		return errors.New("epoch source is unavailable")
	}

	var (
		niErr error
		nmErr error
	)

	ni, err := src.NetworkInfo(ctx, client.PrmNetworkInfo{})
	if err != nil {
		niErr = fmt.Errorf("network info: %w", err)
		p.log.Warn("failed to refresh epoch from NetworkInfo", zap.Error(err))
	} else {
		p.updateEpoch(ni.CurrentEpoch())
	}

	nm, err := src.NetMapSnapshot(ctx, client.PrmNetMapSnapshot{})
	if err != nil {
		nmErr = fmt.Errorf("netmap snapshot: %w", err)
		p.log.Warn("failed to refresh epoch from NetMapSnapshot", zap.Error(err))
	} else {
		p.updateEpoch(nm.Epoch())
		if p.netmapChanged != nil {
			p.updateNetmapVersion(nm.Version())
		}
	}

	if niErr != nil && nmErr != nil {
		return errors.Join(niErr, nmErr)
	}

	return nil
}

// Start begins periodic polling in the background until ctx is canceled.
func (p *EpochPoller) Start(ctx context.Context) {
	go func() {
		ticker := time.NewTicker(p.interval)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				p.log.Info("stopping. Context done")
				return
			case <-ticker.C:
				_ = p.Refresh(ctx)
			}
		}
	}()
}

func (p *EpochPoller) updateEpoch(e uint64) {
	for {
		cur := p.epoch.Load()
		if e <= cur {
			return
		}
		if p.epoch.CompareAndSwap(cur, e) {
			p.log.Info("epoch update", zap.Uint64("epoch", e))
			return
		}
	}
}

func (p *EpochPoller) updateNetmapVersion(v uint64) {
	for {
		cur := p.netmapVersion.Load()
		if v <= cur {
			return
		}
		if p.netmapVersion.CompareAndSwap(cur, v) {
			break
		}
	}

	p.log.Info("network map update", zap.Uint64("version", v))

	select {
	case p.netmapChanged <- struct{}{}:
	default:
	}
}
