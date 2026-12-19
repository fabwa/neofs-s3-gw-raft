package resolver

import (
	"context"
	"errors"
	"fmt"
	"strings"

	apistatus "github.com/nspcc-dev/neofs-sdk-go/client/status"
	"github.com/nspcc-dev/neofs-sdk-go/container"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	"github.com/nspcc-dev/neofs-sdk-go/user"
	"google.golang.org/grpc/metadata"
)

// ErrCatalogUnavailable distinguishes a failed lookup from an unused name.
var ErrCatalogUnavailable = errors.New("container catalog unavailable")

type catalog interface {
	UserContainers(context.Context, user.ID) ([]cid.ID, error)
	Container(context.Context, cid.ID) (*container.Container, error)
}

type catalogResolver struct{ source catalog }

// NewCatalogContainer resolves names via the storage nodes' domain index.
func NewCatalogContainer(source catalog) *Container {
	return &Container{resolver: catalogResolver{source}}
}

func (r catalogResolver) ResolveCID(ctx context.Context, name, namespace string) (cid.ID, error) {
	domain := nnsContainerDomain(name, namespace)
	// A proxy or an older node may drop or ignore the filter. Always match
	// against the returned descriptor, never trust the first returned ID.
	listCtx := metadata.AppendToOutgoingContext(ctx, "neofs-container-domain", domain)
	ids, err := r.source.UserContainers(listCtx, user.ID{})
	if err != nil {
		return cid.ID{}, fmt.Errorf("%w: list: %w", ErrCatalogUnavailable, err)
	}
	for _, id := range ids {
		c, err := r.source.Container(ctx, id)
		if errors.Is(err, apistatus.ErrContainerNotFound) {
			continue
		}
		if err != nil {
			return cid.ID{}, fmt.Errorf("%w: get: %w", ErrCatalogUnavailable, err)
		}
		d := c.ReadDomain()
		if d.Name() != "" && strings.EqualFold(d.Name()+"."+d.Zone(), domain) {
			return id, nil
		}
	}
	return cid.ID{}, ErrNotFound
}
