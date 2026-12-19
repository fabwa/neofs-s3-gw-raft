package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/nspcc-dev/neo-go/pkg/crypto/keys"
	"github.com/nspcc-dev/neo-go/pkg/util"
	"github.com/nspcc-dev/neofs-s3-gw/api"
	"github.com/nspcc-dev/neofs-s3-gw/api/auth"
	"github.com/nspcc-dev/neofs-s3-gw/api/cache"
	"github.com/nspcc-dev/neofs-s3-gw/api/handler"
	"github.com/nspcc-dev/neofs-s3-gw/api/layer"
	"github.com/nspcc-dev/neofs-s3-gw/api/metrics"
	"github.com/nspcc-dev/neofs-s3-gw/api/notifications"
	"github.com/nspcc-dev/neofs-s3-gw/api/resolver"
	"github.com/nspcc-dev/neofs-s3-gw/internal/neofs"
	"github.com/nspcc-dev/neofs-s3-gw/internal/neofs/contracts"
	"github.com/nspcc-dev/neofs-s3-gw/internal/version"
	"github.com/nspcc-dev/neofs-s3-gw/internal/wallet"
	"github.com/nspcc-dev/neofs-sdk-go/client"
	"github.com/nspcc-dev/neofs-sdk-go/netmap"
	"github.com/nspcc-dev/neofs-sdk-go/pool"
	"github.com/nspcc-dev/neofs-sdk-go/session/v2"
	"github.com/nspcc-dev/neofs-sdk-go/user"
	"github.com/spf13/viper"
	"go.uber.org/zap"
)

type (
	// App is the main application structure.
	App struct {
		ctr     auth.Center
		log     *zap.Logger
		cfg     *viper.Viper
		neoFS   *neofs.NeoFS
		gateKey *keys.PrivateKey
		nc      *notifications.Controller
		obj     layer.Client
		api     api.Handler

		servers []Server

		metrics           *appMetrics
		resolverContainer *resolver.Container
		services          []*Service
		settings          *appSettings
		maxClients        api.MaxClients
		contracts         contracts.ResolvedContracts
		chainEnabled      bool

		webDone chan struct{}
		wrkDone chan struct{}

		poolPrm pool.InitParameters
	}

	appSettings struct {
		logLevel      zap.AtomicLevel
		policies      *placementPolicy
		policyService *storagePolicyService
	}

	Logger struct {
		logger *zap.Logger
		lvl    zap.AtomicLevel
	}

	appMetrics struct {
		logger   *zap.Logger
		provider GateMetricsCollector
		mu       sync.RWMutex
		enabled  bool
	}

	GateMetricsCollector interface {
		SetHealth(healthStatus)
		Unregister()
	}

	placementPolicy struct {
		mu            sync.RWMutex
		defaultPolicy netmap.PlacementPolicy
		regionMap     map[string]netmap.PlacementPolicy
	}
)

// useFSChain preserves existing configurations that supply RPC endpoints.
// A gateway configured with storage peers alone needs no blockchain.
func useFSChain(v *viper.Viper) bool {
	if v.IsSet(cfgFSChainEnabled) {
		return v.GetBool(cfgFSChainEnabled)
	}
	return len(v.GetStringSlice(cfgRPCEndpoints)) != 0
}

func validateChainlessConfig(v *viper.Viper) error {
	for _, key := range []string{cfgPolicyLocationsContractName, cfgContainerMetadataPolicy} {
		if v.GetString(key) != "" {
			return fmt.Errorf("%s is not supported when %s is false", key, cfgFSChainEnabled)
		}
	}
	if len(fetchPeers(zap.NewNop(), v)) == 0 {
		return fmt.Errorf("at least one peer in %s is required when %s is false", cfgPeers, cfgFSChainEnabled)
	}
	return nil
}

func newApp(ctx context.Context, log *Logger, v *viper.Viper) *App {
	chainEnabled := useFSChain(v)

	var (
		rpcHTTPEndpoints  []string
		resolvedContracts contracts.ResolvedContracts
		err               error
	)

	if chainEnabled {
		rpcHTTPEndpoints = v.GetStringSlice(cfgRPCEndpoints)

		resolvedContracts, err = contracts.ResolveContracts(ctx, log.logger, rpcHTTPEndpoints)
		if err != nil {
			log.logger.Fatal("resolve contracts failed", zap.Error(err), zap.Strings("endpoints", rpcHTTPEndpoints))
		}
	} else {
		if err = validateChainlessConfig(v); err != nil {
			log.logger.Fatal("invalid chainless configuration", zap.Error(err))
		}
		if eps := v.GetStringSlice(cfgRPCEndpoints); len(eps) > 0 {
			log.logger.Warn("ignoring fschain endpoints in blockchain-free mode", zap.Strings("endpoints", eps))
		}
		log.logger.Info("starting in blockchain-free storage node mode (no Neo RPC, no NNS, no contract AccessBox)")
	}

	poolPrm, key := getPoolParams(log.logger, v)

	var (
		conns         *pool.Pool
		netmapVersion uint64
		peers         []string
	)

	if chainEnabled && v.GetBool(cfgPeersFromNetmap) {
		netmapVersion, peers = getNetmapPeers(ctx, log.logger, v, resolvedContracts.NetMapContract)
		conns, err = dialPool(ctx, poolPrm, pool.NewFlatNodeParams(peers))
	} else {
		conns, err = dialPool(ctx, poolPrm, fetchPeers(log.logger, v))
	}

	if err != nil {
		log.logger.Fatal("failed to create connection pool", zap.Error(err))
	}

	signer := user.NewAutoIDSignerRFC6979(key.PrivateKey)

	// authmate doesn't require anonKey for work, but let's create random one.
	anonKey, err := keys.NewPrivateKey()
	if err != nil {
		log.logger.Fatal("newApp: couldn't generate random key", zap.Error(err))
	}
	anonSigner := user.NewAutoIDSignerRFC6979(anonKey.PrivateKey)
	log.logger.Info("anonymous signer", zap.String("pub key", hex.EncodeToString(anonKey.PublicKey().Bytes())), zap.String("userID", anonSigner.UserID().String()))

	ni, err := conns.NetworkInfo(ctx, client.PrmNetworkInfo{})
	if err != nil {
		log.logger.Fatal("newApp: networkInfo", zap.Error(err))
	}

	initialEpoch := ni.CurrentEpoch()
	if !chainEnabled {
		nm, nmErr := conns.NetMapSnapshot(ctx, client.PrmNetMapSnapshot{})
		if nmErr != nil {
			if v.GetBool(cfgPeersFromNetmap) {
				log.logger.Fatal("failed to read netmap snapshot", zap.Error(nmErr))
			}
			log.logger.Warn("failed to seed epoch from netmap snapshot; using NetworkInfo epoch", zap.Error(nmErr))
		} else {
			if nm.Epoch() > initialEpoch {
				initialEpoch = nm.Epoch()
			}
			netmapVersion = nm.Version()

			if v.GetBool(cfgPeersFromNetmap) {
				peers = neofs.NetMapEndpoints(log.logger, nm)
				if len(peers) == 0 {
					log.logger.Fatal("no usable nodes in network map snapshot")
				}
				log.logger.Info("using nodes from network map snapshot", zap.Uint64("version", netmapVersion), zap.Strings("addresses", peers))

				next, dialErr := dialPool(ctx, poolPrm, pool.NewFlatNodeParams(peers))
				if dialErr != nil {
					log.logger.Fatal("failed to create connection pool from netmap snapshot", zap.Error(dialErr))
				}
				_ = conns.Close()
				conns = next
			}
		}
	}

	neofsCfg := neofs.Config{
		MaxObjectSize:           int64(ni.MaxObjectSize()),
		IsSlicerEnabled:         v.GetBool(cfgSlicerEnabled),
		ContainerMetadataPolicy: v.GetString(cfgContainerMetadataPolicy),
	}

	switch neofsCfg.ContainerMetadataPolicy {
	case neofs.ContainerMetaDataPolicyOptimistic:
	case neofs.ContainerMetaDataPolicyStrict:
	case "":
	default:
		log.logger.Fatal("unsupported config value", zap.String("option", cfgContainerMetadataPolicy))
	}

	var (
		neoFS         *neofs.NeoFS
		epochListener *neofs.EpochListener
		epochPoller   *neofs.EpochPoller
		nnsResolver   session.NNSResolver
	)

	if chainEnabled {
		var wsEndpoints = make([]string, len(rpcHTTPEndpoints))
		for i, endpoint := range rpcHTTPEndpoints {
			wsEndpoints[i], err = httpToWS(endpoint)
			if err != nil {
				log.logger.Fatal("endpoint conversion failed", zap.Error(err), zap.String("enpoint", endpoint))
			}
		}

		epochListener = neofs.NewEpochListener(wsEndpoints, log.logger, resolvedContracts.NetMapContract)
		neoFS = neofs.NewNeoFS(conns, signer, anonSigner, neofsCfg, epochListener)
		nnsResolver = contracts.NewNNSResolver(resolvedContracts.NNSContractReader)
	} else {
		epochPoller = neofs.NewEpochPoller(func() neofs.NetworkEpochSource {
			return neoFS.Pool()
		}, log.logger, neofs.DefaultEpochRefreshInterval)
		epochPoller.Seed(initialEpoch)
		neoFS = neofs.NewNeoFS(conns, signer, anonSigner, neofsCfg, epochPoller)
		nnsResolver = contracts.NewNoOpNNSResolver()
	}

	// prepare auth center
	ctr := auth.New(
		neofs.NewAuthmateNeoFS(neoFS),
		key,
		v.GetStringSlice(cfgAllowedAccessKeyIDPrefixes),
		v.GetString(cfgNamespace),
		getAccessBoxCacheConfig(v, log.logger),
		nnsResolver,
		resolvedContracts.AccessBoxContractReader,
	)

	app := &App{
		ctr:     ctr,
		log:     log.logger,
		cfg:     v,
		neoFS:   neoFS,
		gateKey: key,

		webDone: make(chan struct{}, 1),
		wrkDone: make(chan struct{}, 1),

		poolPrm: poolPrm,

		maxClients:   newMaxClients(v),
		settings:     newAppSettings(ctx, log, v, chainEnabled),
		contracts:    resolvedContracts,
		chainEnabled: chainEnabled,
	}

	if chainEnabled {
		if v.GetBool(cfgPeersFromNetmap) {
			go app.watchNetmap(ctx, epochListener.WatchNetmap(netmapVersion), rpcHTTPEndpoints, resolvedContracts.NetMapContract)
		}

		epochListener.ListenNotifications(ctx)
	} else {
		if v.GetBool(cfgPeersFromNetmap) {
			go app.watchNetmapFromPool(ctx, epochPoller.WatchNetmap(netmapVersion), peers)
		}

		epochPoller.Start(ctx)
	}

	app.init(ctx, anonSigner, neoFS)

	return app
}

func (a *App) init(ctx context.Context, anonSigner user.Signer, neoFS *neofs.NeoFS) {
	a.initAPI(ctx, anonSigner, neoFS)
	a.initMetrics(neoFS.Pool)
	a.initServers(ctx)
}

func (a *App) initLayer(ctx context.Context, anonSigner user.Signer, neoFS *neofs.NeoFS) {
	a.initResolver(ctx)

	var err error
	layerCfg := &layer.Config{
		Caches:    getCacheOptions(a.cfg, a.log),
		GateKey:   a.gateKey,
		Anonymous: anonSigner.UserID(),
		Resolver:  a.resolverContainer,
	}

	// prepare object layer
	a.obj = layer.NewLayer(a.log, neoFS, layerCfg)

	if a.cfg.GetBool(cfgEnableNATS) {
		nopts := getNotificationsOptions(a.cfg, a.log)
		a.nc, err = notifications.NewController(nopts, a.log)
		if err != nil {
			a.log.Fatal("failed to enable notifications", zap.Error(err))
		}

		if err = a.obj.Initialize(ctx, a.nc); err != nil {
			a.log.Fatal("couldn't initialize layer", zap.Error(err))
		}
	}
}

func loadLocations(v *viper.Viper) (map[string]string, error) {
	var (
		rawLocations = v.GetStringMap(cfgPolicyLocations)
		locations    = make(map[string]string, len(rawLocations))
	)

	for key, val := range rawLocations {
		if s, ok := val.(string); ok {
			locations[key] = s
			continue
		}

		return nil, fmt.Errorf("location %q value is not a string: %s", key, val)
	}

	return locations, nil
}

func newAppSettings(ctx context.Context, log *Logger, v *viper.Viper, chainEnabled bool) *appSettings {
	locations, err := loadLocations(v)
	if err != nil {
		log.logger.Fatal("load locations failed", zap.Error(err))
	}

	policies, err := newPlacementPolicy(getDefaultPolicyValue(v), v.GetString(cfgPolicyRegionMapFile), locations)
	if err != nil {
		log.logger.Fatal("failed to create new policy mapping", zap.Error(err))
	}

	var policyProvider servicePolicyProvider = &noOpStoragePolicyProvider{}

	if contractName := v.GetString(cfgPolicyLocationsContractName); contractName != "" {
		if !chainEnabled {
			log.logger.Fatal("contract storage policy provider is not supported in blockchain-free mode", zap.String("contract_name", contractName))
		}
		policyProvider, err = newStoragePolicyProvider(ctx, contractName, v.GetStringSlice(cfgRPCEndpoints))
		if err != nil {
			log.logger.Fatal("failed to init provider", zap.Error(err))
		}
	}

	return &appSettings{
		logLevel:      log.lvl,
		policies:      policies,
		policyService: newStoragePolicyService(policyProvider),
	}
}

func getDefaultPolicyValue(v *viper.Viper) string {
	defaultPolicyStr := handler.DefaultPolicy
	if v.IsSet(cfgPolicyDefault) {
		defaultPolicyStr = v.GetString(cfgPolicyDefault)
	}

	return defaultPolicyStr
}

func (a *App) initAPI(ctx context.Context, anonSigner user.Signer, neoFS *neofs.NeoFS) {
	a.initLayer(ctx, anonSigner, neoFS)
	a.initHandler()
}

func (a *App) initMetrics(p func() *pool.Pool) {
	gateMetricsProvider := newGateMetrics(p)
	gateMetricsProvider.SetGWVersion(version.Version)
	a.metrics = newAppMetrics(a.log, gateMetricsProvider, a.cfg.GetBool(cfgPrometheusEnabled))
}

func (a *App) initResolver(ctx context.Context) {
	if !a.chainEnabled {
		a.log.Info("resolving bucket domains via storage nodes")
		a.resolverContainer = resolver.NewCatalogContainer(a.neoFS)
		return
	}

	endpoints := a.cfg.GetStringSlice(cfgRPCEndpoints)

	a.log.Info("rpc endpoints", zap.Strings("address", endpoints))

	res, err := resolver.NewContainer(ctx, endpoints)
	if err != nil {
		a.log.Fatal("resolver", zap.Error(err))
	}

	a.resolverContainer = res
}

func newMaxClients(cfg *viper.Viper) api.MaxClients {
	maxClientsCount := cfg.GetInt(cfgMaxClientsCount)
	if maxClientsCount <= 0 {
		maxClientsCount = defaultMaxClientsCount
	}

	maxClientsDeadline := cfg.GetDuration(cfgMaxClientsDeadline)
	if maxClientsDeadline <= 0 {
		maxClientsDeadline = defaultMaxClientsDeadline
	}

	return api.NewMaxClientsMiddleware(maxClientsCount, maxClientsDeadline)
}

func getPoolParams(logger *zap.Logger, cfg *viper.Viper) (pool.InitParameters, *keys.PrivateKey) {
	poolStat := metrics.NewPoolMetrics()

	var prm pool.InitParameters
	prm.SetStatisticCallback(poolStat.OperationCallback)
	if !useFSChain(cfg) {
		prm.UseV2Sessions()
	}

	password := wallet.GetPassword(cfg, cfgWalletPassphrase)
	key, err := wallet.GetKeyFromPath(cfg.GetString(cfgWalletPath), cfg.GetString(cfgWalletAddress), password)
	if err != nil {
		logger.Fatal("could not load NeoFS private key", zap.Error(err))
	}

	signer := user.NewAutoIDSignerRFC6979(key.PrivateKey)
	prm.SetSigner(signer)
	logger.Info("using credentials", zap.String("pub key", hex.EncodeToString(key.PublicKey().Bytes())), zap.Stringer("userID", signer.UserID()))

	connTimeout := cfg.GetDuration(cfgConnectTimeout)
	if connTimeout <= 0 {
		connTimeout = defaultConnectTimeout
	}
	prm.SetNodeDialTimeout(connTimeout)

	streamTimeout := cfg.GetDuration(cfgStreamTimeout)
	if streamTimeout <= 0 {
		streamTimeout = defaultStreamTimeout
	}
	prm.SetNodeStreamTimeout(streamTimeout)

	healthCheckTimeout := cfg.GetDuration(cfgHealthcheckTimeout)
	if healthCheckTimeout <= 0 {
		healthCheckTimeout = defaultHealthcheckTimeout
	}
	prm.SetHealthcheckTimeout(healthCheckTimeout)

	rebalanceInterval := cfg.GetDuration(cfgRebalanceInterval)
	if rebalanceInterval <= 0 {
		rebalanceInterval = defaultRebalanceInterval
	}
	prm.SetClientRebalanceInterval(rebalanceInterval)

	errorThreshold := cfg.GetUint32(cfgPoolErrorThreshold)
	if errorThreshold <= 0 {
		errorThreshold = defaultPoolErrorThreshold
	}
	prm.SetErrorThreshold(errorThreshold)
	prm.SetLogger(logger)

	return prm, key
}

func getNetmapPeers(ctx context.Context, logger *zap.Logger, cfg *viper.Viper, netMapContract util.Uint160) (uint64, []string) {
	version, endpoints, err := neofs.NetmapNodes(ctx, logger, cfg.GetStringSlice(cfgRPCEndpoints), netMapContract)
	if err != nil {
		logger.Fatal("failed to read network map", zap.Error(err))
	}

	if len(endpoints) == 0 {
		logger.Fatal("no usable nodes in network map")
	}

	logger.Info("using nodes from network map", zap.Uint64("version", version), zap.Strings("addresses", endpoints))

	return version, endpoints
}

func dialPool(ctx context.Context, prm pool.InitParameters, nodes []pool.NodeParam) (*pool.Pool, error) {
	for _, node := range nodes {
		prm.AddNode(node)
	}

	p, err := pool.NewPool(prm)
	if err != nil {
		return nil, fmt.Errorf("create pool: %w", err)
	}

	if err = p.Dial(ctx); err != nil {
		return nil, fmt.Errorf("dial pool: %w", err)
	}

	return p, nil
}

func (a *App) watchNetmap(ctx context.Context, changed <-chan struct{}, rpcEndpoints []string, netMapContract util.Uint160) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-changed:
			a.updatePeers(ctx, rpcEndpoints, netMapContract)
		}
	}
}

func (a *App) watchNetmapFromPool(ctx context.Context, changed <-chan struct{}, active []string) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-changed:
			nm, err := a.neoFS.Pool().NetMapSnapshot(ctx, client.PrmNetMapSnapshot{})
			if err != nil {
				a.log.Warn("failed to read network map snapshot", zap.Error(err))
				continue
			}

			// A new map version can still advertise the same gateway endpoints.
			endpoints := neofs.NetMapEndpoints(a.log, nm)
			if !slices.Equal(active, endpoints) && a.applyNetmapEndpoints(ctx, nm.Version(), endpoints) {
				active = endpoints
			}
		}
	}
}

func (a *App) updatePeers(ctx context.Context, rpcEndpoints []string, netMapContract util.Uint160) {
	version, endpoints, err := neofs.NetmapNodes(ctx, a.log, rpcEndpoints, netMapContract)
	if err != nil {
		a.log.Warn("failed to read network map", zap.Error(err))
		return
	}

	a.applyNetmapEndpoints(ctx, version, endpoints)
}

func (a *App) applyNetmapEndpoints(ctx context.Context, version uint64, endpoints []string) bool {
	if len(endpoints) == 0 {
		a.log.Warn("no usable nodes in network map, keep using the current connection pool", zap.Uint64("version", version))
		return false
	}

	p, err := dialPool(ctx, a.poolPrm, pool.NewFlatNodeParams(endpoints))
	if err != nil {
		a.log.Warn("failed to update connection pool, keep using the current one",
			zap.Uint64("version", version), zap.Strings("addresses", endpoints), zap.Error(err))
		return false
	}

	var old = a.neoFS.SetPool(p)

	a.log.Info("connection pool updated", zap.Uint64("version", version), zap.Strings("addresses", endpoints))

	time.AfterFunc(poolCloseDelay, func() {
		if err := old.Close(); err != nil {
			a.log.Warn("failed to close previous connection pool", zap.Error(err))
		}
	})
	return true
}

func newPlacementPolicy(defaultPolicy string, regionPolicyFilepath string, locations map[string]string) (*placementPolicy, error) {
	policies := &placementPolicy{
		regionMap: make(map[string]netmap.PlacementPolicy),
	}

	return policies, policies.update(defaultPolicy, regionPolicyFilepath, locations)
}

func (p *placementPolicy) Default() netmap.PlacementPolicy {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.defaultPolicy
}

func (p *placementPolicy) Get(name string) (netmap.PlacementPolicy, bool) {
	p.mu.RLock()
	policy, ok := p.regionMap[name]
	p.mu.RUnlock()

	return policy, ok
}

func parsePolicies(regionMap map[string]netmap.PlacementPolicy, locations map[string]string) error {
	var err error

	for location, policy := range locations {
		var pp netmap.PlacementPolicy
		if err = pp.DecodeString(policy); err == nil {
			regionMap[location] = pp
			continue
		}

		if err = pp.UnmarshalJSON([]byte(policy)); err == nil {
			regionMap[location] = pp
			continue
		}

		return fmt.Errorf("%q: %w", location, err)
	}

	return nil
}

func (p *placementPolicy) update(defaultPolicy string, regionPolicyFilepath string, locations map[string]string) error {
	var defaultPlacementPolicy netmap.PlacementPolicy
	if err := defaultPlacementPolicy.DecodeString(defaultPolicy); err != nil {
		return fmt.Errorf("parse default policy '%s': %w", defaultPolicy, err)
	}

	regionPolicyMap, err := readRegionMap(regionPolicyFilepath)
	if err != nil {
		return fmt.Errorf("read region map file: %w", err)
	}

	regionMap := make(map[string]netmap.PlacementPolicy, len(regionPolicyMap)+len(locations))
	if err = parsePolicies(regionMap, regionPolicyMap); err != nil {
		return fmt.Errorf("parse region map: %w", err)
	}

	if err = parsePolicies(regionMap, locations); err != nil {
		return fmt.Errorf("parse locations: %w", err)
	}

	p.mu.Lock()
	p.defaultPolicy = defaultPlacementPolicy
	p.regionMap = regionMap
	p.mu.Unlock()

	return nil
}

func newAppMetrics(logger *zap.Logger, provider GateMetricsCollector, enabled bool) *appMetrics {
	if !enabled {
		logger.Warn("metrics are disabled")
	}
	return &appMetrics{
		logger:   logger,
		provider: provider,
		enabled:  enabled,
	}
}

func (m *appMetrics) SetEnabled(enabled bool) {
	if !enabled {
		m.logger.Warn("metrics are disabled")
	}

	m.mu.Lock()
	m.enabled = enabled
	m.mu.Unlock()
}

func (m *appMetrics) SetHealth(status healthStatus) {
	m.mu.RLock()
	if !m.enabled {
		m.mu.RUnlock()
		return
	}
	m.mu.RUnlock()

	m.provider.SetHealth(status)
}

func (m *appMetrics) Shutdown() {
	m.mu.Lock()
	if m.enabled {
		m.provider.SetHealth(healthStatusUnhealthy)
		m.enabled = false
	}
	m.provider.Unregister()
	m.mu.Unlock()
}

// Wait waits for an application to finish.
//
// Pre-logs a message about the launch of the application mentioning its
// version (version.Version) and its name (neofs-s3-gw). At the end, it writes
// about the stop to the log.
func (a *App) Wait() {
	a.log.Info("application started",
		zap.String("name", "neofs-s3-gw"),
		zap.String("version", version.Version),
	)

	a.setHealthStatus(healthStatusReady)

	<-a.webDone // wait for web-server to be stopped

	a.log.Info("application finished")
}

func (a *App) setHealthStatus(status healthStatus) {
	a.metrics.SetHealth(status)
}

// Serve runs HTTP server to handle S3 API requests.
func (a *App) Serve(ctx context.Context) {
	// Attach S3 API:
	domains := a.cfg.GetStringSlice(cfgListenDomains)
	a.log.Info("fetch domains, prepare to use API", zap.Strings("domains", domains))
	router := api.NewRouter()
	api.Attach(router, domains, a.maxClients, a.api, a.ctr, a.log)

	// Use mux.Router as http.Handler
	srv := new(http.Server)
	srv.Handler = router
	srv.ErrorLog = zap.NewStdLog(a.log)

	a.setHealthStatus(healthStatusStaring)
	a.startServices()

	for i := range a.servers {
		go func(i int) {
			a.log.Info("starting server", zap.String("address", a.servers[i].Address()))

			if err := srv.Serve(a.servers[i].Listener()); err != nil && !errors.Is(err, http.ErrServerClosed) {
				a.log.Fatal("listen and serve", zap.Error(err))
			}
		}(i)
	}

	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGHUP)

LOOP:
	for {
		select {
		case <-ctx.Done():
			break LOOP
		case <-sigs:
			a.configReload(ctx)
		}
	}

	ctx, cancel := shutdownContext(ctx)
	defer cancel()

	a.log.Info("stopping server", zap.Error(srv.Shutdown(ctx)))

	a.metrics.Shutdown()
	a.stopServices(ctx)
	a.setHealthStatus(healthStatusUnhealthy)
	a.contracts.Close()

	close(a.webDone)
}

func shutdownContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, defaultShutdownTimeout)
}

func (a *App) configReload(ctx context.Context) {
	a.log.Info("SIGHUP config reload started")

	if !a.cfg.IsSet(cmdConfig) {
		a.log.Warn("failed to reload config because it's missed")
		return
	}
	if err := readConfig(a.cfg); err != nil {
		a.log.Warn("failed to reload config", zap.Error(err))
		return
	}

	if useFSChain(a.cfg) != a.chainEnabled {
		a.log.Warn("changing fschain.enabled requires restart", zap.Bool("active", a.chainEnabled), zap.Bool("configured", useFSChain(a.cfg)))
	}

	if !a.chainEnabled {
		if err := validateChainlessConfig(a.cfg); err != nil {
			a.log.Warn("skipping incompatible config reload", zap.Error(err))
			return
		}
	}
	if a.chainEnabled {
		if err := a.resolverContainer.UpdateResolvers(ctx, a.cfg.GetStringSlice(cfgRPCEndpoints)); err != nil {
			a.log.Warn("failed to update resolvers", zap.Error(err))
		}
	}

	if err := a.updateServers(); err != nil {
		a.log.Warn("failed to reload server parameters", zap.Error(err))
	}

	ctx, cancel := shutdownContext(ctx)
	defer cancel()
	a.stopServices(ctx)
	a.startServices()

	a.updateSettings(ctx)

	a.metrics.SetEnabled(a.cfg.GetBool(cfgPrometheusEnabled))
	a.setHealthStatus(healthStatusReady)

	a.log.Info("SIGHUP config reload completed")
}

func (a *App) updateSettings(ctx context.Context) {
	if lvl, err := getLogLevel(a.cfg); err != nil {
		a.log.Warn("log level won't be updated", zap.Error(err))
	} else {
		a.settings.logLevel.SetLevel(lvl)
	}

	regions, err := loadLocations(a.cfg)
	if err != nil {
		a.log.Warn("locations won't be updated", zap.Error(err))
	}

	if err := a.settings.policies.update(getDefaultPolicyValue(a.cfg), a.cfg.GetString(cfgPolicyRegionMapFile), regions); err != nil {
		a.log.Warn("policies won't be updated", zap.Error(err))
	}

	var policyProvider servicePolicyProvider = &noOpStoragePolicyProvider{}
	if contractName := a.cfg.GetString(cfgPolicyLocationsContractName); contractName != "" {
		if !a.chainEnabled {
			a.log.Warn("ignoring placement_policy.contract_name in blockchain-free mode", zap.String("contract_name", contractName))
		} else {
			policyProvider, err = newStoragePolicyProvider(ctx, contractName, a.cfg.GetStringSlice(cfgRPCEndpoints))
			if err != nil {
				a.log.Warn("failed to init policy provider", zap.Error(err))
			}
		}
	}

	a.settings.policyService.UpdateProvider(policyProvider)
}

func (a *App) startServices() {
	a.services = a.services[:0]

	pprofService := NewPprofService(a.cfg, a.log)
	a.services = append(a.services, pprofService)
	go pprofService.Start()

	prometheusService := NewPrometheusService(a.cfg, a.log)
	a.services = append(a.services, prometheusService)
	go prometheusService.Start()
}

func (a *App) initServers(ctx context.Context) {
	serversInfo := fetchServers(a.cfg)

	a.servers = make([]Server, len(serversInfo))
	for i, serverInfo := range serversInfo {
		a.log.Info("added server",
			zap.String("address", serverInfo.Address), zap.Bool("tls enabled", serverInfo.TLS.Enabled),
			zap.String("tls cert", serverInfo.TLS.CertFile), zap.String("tls key", serverInfo.TLS.KeyFile))
		a.servers[i] = newServer(ctx, serverInfo, a.log)
	}
}

func (a *App) updateServers() error {
	serversInfo := fetchServers(a.cfg)

	if len(serversInfo) != len(a.servers) {
		return fmt.Errorf("invalid servers configuration: amount mismatch: old '%d', new '%d", len(a.servers), len(serversInfo))
	}

	for i, serverInfo := range serversInfo {
		if serverInfo.Address != a.servers[i].Address() {
			return fmt.Errorf("invalid servers configuration: addresses mismatch: old '%s', new '%s", a.servers[i].Address(), serverInfo.Address)
		}

		if serverInfo.TLS.Enabled {
			if err := a.servers[i].UpdateCert(serverInfo.TLS.CertFile, serverInfo.TLS.KeyFile); err != nil {
				return fmt.Errorf("failed to update tls certs: %w", err)
			}
		}
	}

	return nil
}

func (a *App) stopServices(ctx context.Context) {
	for _, svc := range a.services {
		svc.ShutDown(ctx)
	}
}

func getNotificationsOptions(v *viper.Viper, l *zap.Logger) *notifications.Options {
	cfg := notifications.Options{}
	cfg.URL = v.GetString(cfgNATSEndpoint)
	cfg.Timeout = v.GetDuration(cfgNATSTimeout)
	if cfg.Timeout <= 0 {
		l.Error("invalid lifetime, using default value (in seconds)",
			zap.String("parameter", cfgNATSTimeout),
			zap.Duration("value in config", cfg.Timeout),
			zap.Duration("default", notifications.DefaultTimeout))
		cfg.Timeout = notifications.DefaultTimeout
	}
	cfg.TLSCertFilepath = v.GetString(cfgNATSTLSCertFile)
	cfg.TLSAuthPrivateKeyFilePath = v.GetString(cfgNATSAuthPrivateKeyFile)
	cfg.RootCAFiles = v.GetStringSlice(cfgNATSRootCAFiles)

	return &cfg
}

func getCacheOptions(v *viper.Viper, l *zap.Logger) *layer.CachesConfig {
	cacheCfg := layer.DefaultCachesConfigs(l)

	cacheCfg.Objects.Lifetime = getLifetime(v, l, cfgObjectsCacheLifetime, cacheCfg.Objects.Lifetime)
	cacheCfg.Objects.Size = getSize(v, l, cfgObjectsCacheSize, cacheCfg.Objects.Size)

	cacheCfg.ObjectsList.Lifetime = getLifetime(v, l, cfgListObjectsCacheLifetime, cacheCfg.ObjectsList.Lifetime)
	cacheCfg.ObjectsList.Size = getSize(v, l, cfgListObjectsCacheSize, cacheCfg.ObjectsList.Size)

	cacheCfg.Buckets.Lifetime = getLifetime(v, l, cfgBucketsCacheLifetime, cacheCfg.Buckets.Lifetime)
	cacheCfg.Buckets.Size = getSize(v, l, cfgBucketsCacheSize, cacheCfg.Buckets.Size)

	// Zero lifetime disables the names cache.
	if !v.IsSet(cfgNamesCacheLifetime) || v.GetDuration(cfgNamesCacheLifetime) != 0 {
		cacheCfg.Names.Lifetime = getLifetime(v, l, cfgNamesCacheLifetime, cacheCfg.Names.Lifetime)
	}
	cacheCfg.Names.Size = getSize(v, l, cfgNamesCacheSize, cacheCfg.Names.Size)

	cacheCfg.System.Lifetime = getLifetime(v, l, cfgSystemCacheLifetime, cacheCfg.System.Lifetime)
	cacheCfg.System.Size = getSize(v, l, cfgSystemCacheSize, cacheCfg.System.Size)

	cacheCfg.AccessControl.Lifetime = getLifetime(v, l, cfgAccessControlCacheLifetime, cacheCfg.AccessControl.Lifetime)
	cacheCfg.AccessControl.Size = getSize(v, l, cfgAccessControlCacheSize, cacheCfg.AccessControl.Size)

	return cacheCfg
}

func getLifetime(v *viper.Viper, l *zap.Logger, cfgEntry string, defaultValue time.Duration) time.Duration {
	if v.IsSet(cfgEntry) {
		lifetime := v.GetDuration(cfgEntry)
		if lifetime <= 0 {
			l.Error("invalid lifetime, using default value (in seconds)",
				zap.String("parameter", cfgEntry),
				zap.Duration("value in config", lifetime),
				zap.Duration("default", defaultValue))
		} else {
			return lifetime
		}
	}
	return defaultValue
}

func getSize(v *viper.Viper, l *zap.Logger, cfgEntry string, defaultValue int) int {
	if v.IsSet(cfgEntry) {
		size := v.GetInt(cfgEntry)
		if size <= 0 {
			l.Error("invalid cache size, using default value",
				zap.String("parameter", cfgEntry),
				zap.Int("value in config", size),
				zap.Int("default", defaultValue))
		} else {
			return size
		}
	}
	return defaultValue
}

func getAccessBoxCacheConfig(v *viper.Viper, l *zap.Logger) *cache.Config {
	cacheCfg := cache.DefaultAccessBoxConfig(l)
	// Without FSChain, deleting the credential object is the revocation signal.
	// Do not continue authenticating with a cached session after deletion.
	if !useFSChain(v) {
		cacheCfg.Disabled = true
		return cacheCfg
	}

	cacheCfg.Lifetime = getLifetime(v, l, cfgAccessBoxCacheLifetime, cacheCfg.Lifetime)
	cacheCfg.Size = getSize(v, l, cfgAccessBoxCacheSize, cacheCfg.Size)

	return cacheCfg
}

func (a *App) initHandler() {
	cfg := &handler.Config{
		Policy:                  a.settings.policies,
		PlacementPolicyProvider: a.settings.policyService,
		DefaultMaxAge:           handler.DefaultMaxAge,
		NotificatorEnabled:      a.cfg.GetBool(cfgEnableNATS),
	}

	if a.cfg.IsSet(cfgDefaultMaxAge) {
		defaultMaxAge := a.cfg.GetInt(cfgDefaultMaxAge)

		if defaultMaxAge <= 0 && defaultMaxAge != -1 {
			a.log.Fatal("invalid defaultMaxAge",
				zap.String("parameter", cfgDefaultMaxAge),
				zap.String("value in config", strconv.Itoa(defaultMaxAge)))
		}
		cfg.DefaultMaxAge = defaultMaxAge
	}

	cfg.MaxDeletePerRequest = a.cfg.GetInt(cfgMaxObjectToDeletePerRequest)
	if cfg.MaxDeletePerRequest == 0 {
		cfg.MaxDeletePerRequest = defaultMaxObjectDeletePerRequest
	}

	cfg.ContainerMetadataPolicy = a.cfg.GetString(cfgContainerMetadataPolicy)

	switch cfg.ContainerMetadataPolicy {
	case neofs.ContainerMetaDataPolicyOptimistic:
	case neofs.ContainerMetaDataPolicyStrict:
	case "":
	default:
		a.log.Fatal("unsupported config value", zap.String("option", cfgContainerMetadataPolicy))
	}

	var err error
	a.api, err = handler.New(a.log, a.obj, a.nc, cfg)
	if err != nil {
		a.log.Fatal("could not initialize API handler", zap.Error(err))
	}
}

func readRegionMap(filePath string) (map[string]string, error) {
	regionMap := make(map[string]string)

	if filePath == "" {
		return regionMap, nil
	}

	data, err := os.ReadFile(filePath)
	if err != nil {
		return nil, fmt.Errorf("coudln't read file '%s'", filePath)
	}

	if err = json.Unmarshal(data, &regionMap); err != nil {
		return nil, fmt.Errorf("unmarshal policies: %w", err)
	}

	if _, ok := regionMap[api.DefaultLocationConstraint]; ok {
		return nil, fmt.Errorf("config overrides %s location constraint", api.DefaultLocationConstraint)
	}

	return regionMap, nil
}

func httpToWS(endpoint string) (string, error) {
	u, err := url.Parse(endpoint)
	if err != nil {
		return "", fmt.Errorf("url parse: %w", err)
	}

	if u.Scheme == "http" {
		u.Scheme = "ws"
	}
	if u.Scheme == "https" {
		u.Scheme = "wss"
	}

	u.Path = "/ws"

	return u.String(), nil
}
