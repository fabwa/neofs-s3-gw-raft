package neofs

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nspcc-dev/neofs-sdk-go/client"
	"github.com/nspcc-dev/neofs-sdk-go/netmap"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"
)

type epochSourceStub struct {
	infoEpoch, mapEpoch, version uint64
	infoErr, mapErr              error
	calls                        int
}

func (s *epochSourceStub) NetworkInfo(context.Context, client.PrmNetworkInfo) (netmap.NetworkInfo, error) {
	s.calls++
	var info netmap.NetworkInfo
	info.SetCurrentEpoch(s.infoEpoch)
	return info, s.infoErr
}

func (s *epochSourceStub) NetMapSnapshot(context.Context, client.PrmNetMapSnapshot) (netmap.NetMap, error) {
	var snapshot netmap.NetMap
	snapshot.SetEpoch(s.mapEpoch)
	snapshot.SetVersion(s.version)
	return snapshot, s.mapErr
}

func TestEpochPollerRefresh(t *testing.T) {
	poller := NewEpochPoller(zaptest.NewLogger(t), 5)
	source := &epochSourceStub{infoEpoch: 7, mapEpoch: 9, version: 11}
	snapshots := make(chan netmap.NetMap, 1)
	poller.refresh(t.Context(), source, snapshots)
	require.EqualValues(t, 9, poller.CurrentEpoch())
	require.Len(t, snapshots, 1)
	first := <-snapshots
	require.EqualValues(t, 11, first.Version())

	// A busy discovery worker must not block epoch updates.
	source.infoErr = errors.New("network info unavailable")
	source.mapEpoch = 12
	snapshots <- first
	poller.refresh(t.Context(), source, snapshots)
	require.EqualValues(t, 12, poller.CurrentEpoch())
	require.Equal(t, first, <-snapshots)

	// Offer the same version again so a failed pool switch can retry.
	poller.refresh(t.Context(), source, snapshots)
	require.Len(t, snapshots, 1)
	retry := <-snapshots
	require.Equal(t, first.Version(), retry.Version())
	require.EqualValues(t, 12, retry.Epoch())

	source.infoErr = nil
	source.mapErr = errors.New("network map unavailable")
	source.infoEpoch = 15
	poller.refresh(t.Context(), source, snapshots)
	require.EqualValues(t, 15, poller.CurrentEpoch())
	require.Empty(t, snapshots)

	source.infoErr = errors.New("both calls unavailable")
	source.mapEpoch = 20
	poller.refresh(t.Context(), source, nil)
	require.EqualValues(t, 15, poller.CurrentEpoch())
}

func TestEpochPollerStartAndStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		poller := NewEpochPoller(zaptest.NewLogger(t), 5)
		first := &epochSourceStub{infoEpoch: 3, mapEpoch: 4}
		second := &epochSourceStub{infoEpoch: 42}
		go poller.Run(ctx, func() NetworkEpochSource {
			if first.calls == 0 {
				return first
			}
			return second
		}, nil)
		time.Sleep(epochRefreshInterval)
		synctest.Wait()
		require.EqualValues(t, 5, poller.CurrentEpoch())

		// A pool switch should be visible at the next poll.
		time.Sleep(epochRefreshInterval)
		synctest.Wait()
		require.EqualValues(t, 42, poller.CurrentEpoch())
		cancel()
		synctest.Wait()
		time.Sleep(epochRefreshInterval)
		require.Equal(t, 1, second.calls)
	})
}
