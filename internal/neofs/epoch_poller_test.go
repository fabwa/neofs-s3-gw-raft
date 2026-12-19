package neofs

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nspcc-dev/neofs-sdk-go/client"
	"github.com/nspcc-dev/neofs-sdk-go/netmap"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"
)

type epochSourceStub struct {
	niEpoch atomic.Uint64
	niErr   atomic.Pointer[error]
	nmEpoch atomic.Uint64
	nmVer   atomic.Uint64
	nmErr   atomic.Pointer[error]
	calls   atomic.Int64
}

func (s *epochSourceStub) NetworkInfo(context.Context, client.PrmNetworkInfo) (netmap.NetworkInfo, error) {
	s.calls.Add(1)
	if errPtr := s.niErr.Load(); errPtr != nil && *errPtr != nil {
		return netmap.NetworkInfo{}, *errPtr
	}
	var ni netmap.NetworkInfo
	ni.SetCurrentEpoch(s.niEpoch.Load())
	return ni, nil
}

func (s *epochSourceStub) NetMapSnapshot(context.Context, client.PrmNetMapSnapshot) (netmap.NetMap, error) {
	if errPtr := s.nmErr.Load(); errPtr != nil && *errPtr != nil {
		return netmap.NetMap{}, *errPtr
	}
	var nm netmap.NetMap
	nm.SetEpoch(s.nmEpoch.Load())
	nm.SetVersion(s.nmVer.Load())
	return nm, nil
}

func TestEpochPollerRefresh(t *testing.T) {
	src := &epochSourceStub{}
	p := NewEpochPoller(func() NetworkEpochSource { return src }, zaptest.NewLogger(t), time.Minute)
	changed := p.WatchNetmap(10)

	p.Seed(5)
	require.Equal(t, uint64(5), p.CurrentEpoch())

	// Epoch does not regress.
	p.Seed(3)
	require.Equal(t, uint64(5), p.CurrentEpoch())

	// NetworkInfo advances epoch; NetMapSnapshot advances epoch and version.
	src.niEpoch.Store(7)
	src.nmEpoch.Store(9)
	src.nmVer.Store(11)
	require.NoError(t, p.Refresh(context.Background()))
	require.Equal(t, uint64(9), p.CurrentEpoch())
	select {
	case <-changed:
	default:
		t.Fatal("expected netmap change notification")
	}

	// Same version does not notify again.
	require.NoError(t, p.Refresh(context.Background()))
	select {
	case <-changed:
		t.Fatal("unexpected netmap change notification for unchanged version")
	default:
	}

	// Partial failure still updates from the healthy call.
	niFail := errors.New("network info unavailable")
	src.niErr.Store(&niFail)
	src.nmEpoch.Store(12)
	src.nmVer.Store(12)
	require.NoError(t, p.Refresh(context.Background()))
	require.Equal(t, uint64(12), p.CurrentEpoch())
	select {
	case <-changed:
	default:
		t.Fatal("expected netmap change notification on partial failure")
	}

	// Healthy NetworkInfo works when NetMapSnapshot fails.
	src.niErr.Store(nil)
	nmFail := errors.New("netmap snapshot unavailable")
	src.nmErr.Store(&nmFail)
	src.niEpoch.Store(15)
	require.NoError(t, p.Refresh(context.Background()))
	require.Equal(t, uint64(15), p.CurrentEpoch())

	// Both failing returns joined error and keeps last epoch.
	src.niErr.Store(&niFail)
	err := p.Refresh(context.Background())
	require.ErrorIs(t, err, niFail)
	require.ErrorIs(t, err, nmFail)
	require.Equal(t, uint64(15), p.CurrentEpoch())
}

func TestEpochPollerNilSource(t *testing.T) {
	p := NewEpochPoller(func() NetworkEpochSource { return nil }, zaptest.NewLogger(t), time.Minute)
	require.Error(t, p.Refresh(context.Background()))
}

func TestEpochPollerStartAndStop(t *testing.T) {
	src := &epochSourceStub{}
	src.niEpoch.Store(42)
	src.nmEpoch.Store(42)

	p := NewEpochPoller(func() NetworkEpochSource { return src }, zaptest.NewLogger(t), 10*time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	p.Start(ctx)

	require.Eventually(t, func() bool {
		return p.CurrentEpoch() == 42 && src.calls.Load() >= 2
	}, time.Second, 5*time.Millisecond)

	cancel()
	before := src.calls.Load()
	time.Sleep(30 * time.Millisecond)
	require.LessOrEqual(t, src.calls.Load(), before+1)
}
