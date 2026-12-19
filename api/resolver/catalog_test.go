package resolver

import (
	"context"
	"errors"
	"testing"

	"github.com/nspcc-dev/neofs-sdk-go/container"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	cidtest "github.com/nspcc-dev/neofs-sdk-go/container/id/test"
	"github.com/nspcc-dev/neofs-sdk-go/user"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"
)

type catalogStub struct {
	ids    []cid.ID
	names  map[cid.ID]string
	filter string
	err    error
}

func (s *catalogStub) UserContainers(ctx context.Context, _ user.ID) ([]cid.ID, error) {
	md, _ := metadata.FromOutgoingContext(ctx)
	s.filter = md.Get("neofs-container-domain")[0]
	return s.ids, s.err
}

func (s *catalogStub) Container(_ context.Context, id cid.ID) (*container.Container, error) {
	var c container.Container
	var d container.Domain
	d.SetName(s.names[id])
	c.WriteDomain(d)
	return &c, nil
}

func TestCatalogResolution(t *testing.T) {
	a, b := cidtest.ID(), cidtest.ID()
	s := &catalogStub{ids: []cid.ID{a, b}, names: map[cid.ID]string{a: "logs", b: "logs.dev"}}
	r := CatalogResolver{Source: s}
	got, err := r.ResolveCID(t.Context(), "logs", "dev")
	require.NoError(t, err)
	require.Equal(t, b, got)
	require.Equal(t, "logs.dev.container", s.filter)
	_, err = r.ResolveCID(t.Context(), "logs", "other")
	require.ErrorIs(t, err, ErrNotFound)
	s.err = errors.New("unavailable")
	_, err = r.ResolveCID(t.Context(), "logs", "")
	require.ErrorIs(t, err, ErrCatalogUnavailable)
}
