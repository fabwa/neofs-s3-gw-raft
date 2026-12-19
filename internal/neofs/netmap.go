package neofs

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"iter"
	"math/big"
	"slices"

	"github.com/nspcc-dev/neo-go/pkg/rpcclient"
	"github.com/nspcc-dev/neo-go/pkg/rpcclient/invoker"
	"github.com/nspcc-dev/neo-go/pkg/util"
	"github.com/nspcc-dev/neo-go/pkg/vm/stackitem"
	"github.com/nspcc-dev/neofs-contract/rpc/netmap"
	sdknetmap "github.com/nspcc-dev/neofs-sdk-go/netmap"
	"go.uber.org/zap"
)

// NetmapNodes returns the current NeoFS network map version and addresses of
// the storage nodes that are online in it.
func NetmapNodes(ctx context.Context, log *zap.Logger, rpcEndpoints []string, netMapContract util.Uint160) (uint64, []string, error) {
	var opts rpcclient.Options

	log = log.Named("netmapNodes")

	for _, endpoint := range rpcEndpoints {
		cl, err := rpcclient.New(ctx, endpoint, opts)
		if err != nil {
			log.Info("could not instantiate RPC client", zap.String("endpoint", endpoint), zap.Error(err))
			continue
		}
		defer cl.Close()

		if err = cl.Init(); err != nil {
			log.Info("could not initialize RPC client", zap.String("endpoint", endpoint), zap.Error(err))
			continue
		}

		var (
			inv    = invoker.New(cl, nil)
			reader = netmap.NewReader(inv, netMapContract)
		)

		version, err := reader.NetworkMapVersion()
		if err != nil {
			log.Info("could not get network map version", zap.String("endpoint", endpoint), zap.Error(err))
			continue
		}

		nodes, err := listNodes(inv, reader, version)
		if err != nil {
			log.Info("could not list netmap nodes", zap.String("endpoint", endpoint), zap.Error(err))
			continue
		}

		return version.Uint64(), netmapEndpoints(log, nodes), nil
	}

	return 0, nil, errors.New("could not read network map from any RPC endpoint")
}

func listNodes(inv *invoker.Invoker, reader *netmap.ContractReader, version *big.Int) ([]*netmap.NetmapNode2, error) {
	sess, iter, err := reader.ListNodesVersion(version)
	if err != nil {
		return nil, fmt.Errorf("list nodes: %w", err)
	}

	defer func() {
		_ = inv.TerminateSession(sess)
	}()

	var nodes []*netmap.NetmapNode2

	for {
		items, err := inv.TraverseIterator(sess, &iter, 0)
		if err != nil {
			return nil, fmt.Errorf("traverse nodes: %w", err)
		}

		if len(items) == 0 {
			return nodes, nil
		}

		batch, err := decodeNodes(items)
		if err != nil {
			return nil, err
		}

		nodes = append(nodes, batch...)
	}
}

func decodeNodes(items []stackitem.Item) ([]*netmap.NetmapNode2, error) {
	var nodes = make([]*netmap.NetmapNode2, 0, len(items))

	for _, item := range items {
		node := new(netmap.NetmapNode2)
		if err := node.FromStackItem(item); err != nil {
			return nil, fmt.Errorf("decode netmap node: %w", err)
		}

		nodes = append(nodes, node)
	}

	return nodes, nil
}

// nodeEndpoints preserves node order and takes only the first usable address
// per node, regardless of whether the map came from RPC or a storage peer.
type nodeEndpoints struct {
	addresses []string
	seen      map[string]struct{}
}

func (e *nodeEndpoints) add(addresses iter.Seq[string]) bool {
	for address := range addresses {
		uri, err := nodeAddressToURI(address)
		if err != nil {
			continue
		}
		if _, found := e.seen[uri]; !found {
			e.seen[uri] = struct{}{}
			e.addresses = append(e.addresses, uri)
		}
		return true
	}
	return false
}

func netmapEndpoints(log *zap.Logger, nodes []*netmap.NetmapNode2) []string {
	endpoints := nodeEndpoints{seen: make(map[string]struct{}, len(nodes))}
	for _, node := range nodes {
		if node.State == nil || node.State.Cmp(netmap.NodeStateOnline) != 0 {
			if node.Key != nil {
				log.Info("node has invalid state, or state is not online", zap.String("node_key", node.Key.StringCompressed()))
			}
			continue
		}
		if !endpoints.add(slices.Values(node.Addresses)) {
			log.Debug("skip node with no usable address", zap.Strings("addresses", node.Addresses))
		}
	}
	return endpoints.addresses
}

// NetMapEndpoints returns deduplicated usable addresses of online storage nodes
// from a NeoFS network map snapshot.
func NetMapEndpoints(log *zap.Logger, snapshot sdknetmap.NetMap) []string {
	nodes := snapshot.Nodes()
	endpoints := nodeEndpoints{seen: make(map[string]struct{}, len(nodes))}
	for _, node := range nodes {
		if !node.IsOnline() {
			log.Info("node is not online", zap.String("node_key", hex.EncodeToString(node.PublicKey())))
			continue
		}
		if !endpoints.add(node.NetworkEndpoints()) {
			log.Debug("skip node with no usable address", zap.String("node_key", hex.EncodeToString(node.PublicKey())))
		}
	}
	return endpoints.addresses
}
