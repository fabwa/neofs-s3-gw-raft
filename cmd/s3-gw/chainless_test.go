package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4amz "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/nspcc-dev/neo-go/pkg/crypto/keys"
	"github.com/nspcc-dev/neofs-s3-gw/api/auth"
	"github.com/nspcc-dev/neofs-s3-gw/api/cache"
	"github.com/nspcc-dev/neofs-s3-gw/api/s3errors"
	"github.com/nspcc-dev/neofs-s3-gw/authmate"
	"github.com/nspcc-dev/neofs-s3-gw/creds/accessbox"
	"github.com/nspcc-dev/neofs-s3-gw/creds/tokens"
	"github.com/nspcc-dev/neofs-s3-gw/internal/neofs/contracts"
	apistatus "github.com/nspcc-dev/neofs-sdk-go/client/status"
	cidtest "github.com/nspcc-dev/neofs-sdk-go/container/id/test"
	"github.com/nspcc-dev/neofs-sdk-go/netmap"
	"github.com/nspcc-dev/neofs-sdk-go/object"
	oid "github.com/nspcc-dev/neofs-sdk-go/object/id"
	oidtest "github.com/nspcc-dev/neofs-sdk-go/object/id/test"
	"github.com/nspcc-dev/neofs-sdk-go/session/v2"
	"github.com/nspcc-dev/neofs-sdk-go/user"
	"github.com/spf13/pflag"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

type accessBoxStore struct {
	data    []byte
	removed bool
}

func (s accessBoxStore) CreateObject(context.Context, tokens.PrmObjectCreate) (oid.ID, error) {
	panic("unexpected call")
}

func (s accessBoxStore) ReadObject(context.Context, oid.Address) ([]byte, *object.Object, error) {
	if s.removed {
		return nil, nil, apistatus.ErrObjectAlreadyRemoved
	}
	return s.data, &object.Object{}, nil
}

func signTestRequest(t *testing.T, accessKeyID, secret string) *http.Request {
	t.Helper()

	req := httptest.NewRequest(http.MethodGet, "http://s3.local/"+cidtest.ID().EncodeToString()+"/obj", nil)
	sum := sha256.Sum256(nil)
	payloadHash := hex.EncodeToString(sum[:])

	awsCreds := aws.Credentials{AccessKeyID: accessKeyID, SecretAccessKey: secret}

	signer := v4amz.NewSigner()
	require.NoError(t, signer.SignHTTP(t.Context(), awsCreds, req, payloadHash, "s3", "us-east-1", time.Now().UTC()))
	return req
}

func makeLegacyBox(t *testing.T, gateKey, ownerKey *keys.PrivateKey, nnsOnly bool) (*accessBoxStore, string) {
	t.Helper()

	owner := user.NewAutoIDSignerRFC6979(ownerKey.PrivateKey)
	scope, err := session.NewContext(cidtest.ID(), []session.Verb{session.VerbObjectGet})
	require.NoError(t, err)
	secret := authmate.NewSecret()
	now := time.Now()
	unsigned, err := authmate.BuildUnsignedTokens(authmate.TokenParams{
		Issuer:          owner.UserID(),
		GatesPublicKeys: []*keys.PublicKey{gateKey.PublicKey()},
		Contexts:        []session.Context{scope},
		IssuedAt:        now,
		ExpireAt:        now.Add(time.Hour),
		Secret:          secret,
	})
	require.NoError(t, err)
	require.Len(t, unsigned, 1)
	token := &unsigned[0]
	if nnsOnly {
		require.NoError(t, token.SetSubjects([]session.Target{session.NewTargetNamed("admins.neofs")}))
	}
	require.NoError(t, token.Sign(owner))
	accessKey := hex.EncodeToString(secret)
	box, err := accessbox.PackTokens([]*accessbox.GateData{{AccessKey: accessKey, SessionTokenV2: token}})
	require.NoError(t, err)
	raw, err := box.Marshal()
	require.NoError(t, err)
	return &accessBoxStore{data: raw}, accessKey
}

func TestGatewayBackend(t *testing.T) {
	v := viper.New()
	flags := pflag.NewFlagSet("backend", pflag.ContinueOnError)
	flags.Bool(cfgFSChainEnabled, false, "")
	flags.String(cfgRPCEndpoints, "", "")
	require.NoError(t, v.BindPFlags(flags))
	require.False(t, useFSChain(v))

	v.Set(cfgRPCEndpoints, []string{"http://localhost:30333"})
	require.True(t, useFSChain(v))
	require.NoError(t, flags.Set(cfgFSChainEnabled, "false"))
	require.False(t, useFSChain(v))
	require.NoError(t, flags.Set(cfgFSChainEnabled, "true"))
	require.True(t, useFSChain(v))
}

func TestValidateChainlessConfig(t *testing.T) {
	t.Run("missing peers rejected", func(t *testing.T) {
		v := viper.New()
		v.Set(cfgFSChainEnabled, false)
		require.Error(t, validateChainlessConfig(v))
	})

	t.Run("policy contract rejected", func(t *testing.T) {
		v := viper.New()
		v.Set(cfgFSChainEnabled, false)
		v.Set(cfgPeers+".0.address", "grpc://localhost:8080")
		v.Set(cfgPolicyLocationsContractName, "policy.neofs")
		require.Error(t, validateChainlessConfig(v))
	})

	t.Run("valid peers accepted", func(t *testing.T) {
		v := viper.New()
		v.Set(cfgFSChainEnabled, false)
		v.Set(cfgPeers+".0.address", "grpc://localhost:8080")
		v.Set(cfgRPCEndpoints, []string{"http://ignored:30333"})
		require.NoError(t, validateChainlessConfig(v))
		v.Set(cfgContainerMetadataPolicy, "strict")
		require.ErrorContains(t, validateChainlessConfig(v), cfgContainerMetadataPolicy)
	})
}

func TestChainlessAuth(t *testing.T) {
	gateKey, err := keys.NewPrivateKey()
	require.NoError(t, err)
	ownerKey, err := keys.NewPrivateKey()
	require.NoError(t, err)

	config := getAccessBoxCacheConfig(viper.New(), zap.NewNop())
	t.Run("anonymous request", func(t *testing.T) {
		center := auth.New(nil, gateKey, nil, "", config, contracts.NewNoOpNNSResolver(), nil)
		req := httptest.NewRequest(http.MethodGet, "http://s3.local/"+cidtest.ID().EncodeToString()+"/obj", nil)
		_, err := center.Authenticate(req)
		require.ErrorIs(t, err, auth.ErrNoAuthorizationHeader)
	})

	t.Run("contract access box rejected explicitly", func(t *testing.T) {
		center := auth.New(nil, gateKey, nil, "", config, contracts.NewNoOpNNSResolver(), nil)
		contractID := make([]byte, accessbox.ContractAccessBoxIDSize)
		contractID[0] = 1
		accessKeyID, err := accessbox.EncodeContractAccessKeyID(contractID)
		require.NoError(t, err)
		req := signTestRequest(t, accessKeyID, "secret")
		_, err = center.Authenticate(req)
		require.ErrorIs(t, err, tokens.ErrAccessBoxContractUnavailable)
		require.True(t, s3errors.IsS3Error(err, s3errors.ErrAccessDenied), "got %v", err)
	})

	t.Run("legacy access box with direct ECDSA subject succeeds", func(t *testing.T) {
		source, secret := makeLegacyBox(t, gateKey, ownerKey, false)
		addr := oidtest.Address()
		accessKeyID := strings.ReplaceAll(addr.String(), "/", "0")
		center := auth.New(source, gateKey, nil, "", config, contracts.NewNoOpNNSResolver(), nil)

		box, err := center.Authenticate(signTestRequest(t, accessKeyID, secret))
		require.NoError(t, err)
		require.NotNil(t, box.AccessBox)
		require.NotNil(t, box.AccessBox.Gate.SessionTokenV2)
		require.Equal(t, user.NewFromScriptHash(ownerKey.GetScriptHash()), box.AccessBox.Gate.SessionTokenV2.OriginalIssuer())
	})

	t.Run("legacy access box with NNS-only subject denied", func(t *testing.T) {
		source, secret := makeLegacyBox(t, gateKey, ownerKey, true)
		addr := oidtest.Address()
		accessKeyID := strings.ReplaceAll(addr.String(), "/", "0")
		center := auth.New(source, gateKey, nil, "", config, contracts.NewNoOpNNSResolver(), nil)

		_, err := center.Authenticate(signTestRequest(t, accessKeyID, secret))
		require.ErrorIs(t, err, tokens.ErrInvalidAccessBox)
		require.True(t, s3errors.IsS3Error(err, s3errors.ErrAccessDenied), "got %v", err)
	})
}

func TestAccessBoxRevocation(t *testing.T) {
	gate, err := keys.NewPrivateKey()
	require.NoError(t, err)
	owner, err := keys.NewPrivateKey()
	require.NoError(t, err)
	id := strings.ReplaceAll(oidtest.Address().String(), "/", "0")
	for _, tc := range []struct {
		name     string
		chain    bool
		lifetime string
		want     time.Duration
	}{
		{"chain", true, "", cache.DefaultAccessBoxCacheLifetime},
		{"direct", false, "", cache.DefaultAccessBoxCacheLifetime},
		{"short", false, "3s", 3 * time.Second},
		{"uncached", false, "0s", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				v := viper.New()
				v.Set(cfgFSChainEnabled, tc.chain)
				if tc.lifetime != "" {
					v.Set(cfgAccessBoxCacheLifetime, tc.lifetime)
				}
				cfg := getAccessBoxCacheConfig(v, zap.NewNop())
				require.Equal(t, tc.want, cfg.Lifetime)
				source, secret := makeLegacyBox(t, gate, owner, false)
				center := auth.New(source, gate, nil, "", cfg, contracts.NewNoOpNNSResolver(), nil)
				_, err := center.Authenticate(signTestRequest(t, id, secret))
				require.NoError(t, err)
				source.removed = true
				if tc.want > 0 {
					time.Sleep(tc.want - time.Nanosecond)
					_, err = center.Authenticate(signTestRequest(t, id, secret))
					require.NoError(t, err)
					time.Sleep(2 * time.Nanosecond)
				}
				_, err = center.Authenticate(signTestRequest(t, id, secret))
				require.ErrorIs(t, err, tokens.ErrInvalidAccessBox)
				require.True(t, s3errors.IsS3Error(err, s3errors.ErrAccessDenied))
			})
		})
	}
}

func TestWatchNetmapFromPool(t *testing.T) {
	core, logs := observer.New(zap.WarnLevel)
	app := App{log: zap.New(core)}
	const endpoint = "grpc://localhost:8080"
	var node netmap.NodeInfo
	node.SetOnline()
	node.SetNetworkEndpoints(endpoint)
	var current, empty netmap.NetMap
	current.SetVersion(2)
	current.SetNodes([]netmap.NodeInfo{node})
	empty.SetVersion(3)

	// The same endpoints advance the version without redialing. Older
	// snapshots are ignored. A failed update must retry on the next poll.
	updates := []netmap.NetMap{current, {}, empty, empty}
	snapshots := make(chan netmap.NetMap, len(updates))
	for _, snapshot := range updates {
		snapshots <- snapshot
	}
	close(snapshots)
	app.watchNetmapFromPool(t.Context(), snapshots, 1, []string{endpoint})
	require.Len(t, logs.All(), 2)
	for _, entry := range logs.All() {
		require.Equal(t, empty.Version(), entry.ContextMap()["version"])
	}
}
