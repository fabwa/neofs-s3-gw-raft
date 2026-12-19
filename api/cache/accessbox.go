package cache

import (
	"fmt"
	"time"

	"github.com/bluele/gcache"
	"github.com/nspcc-dev/neofs-s3-gw/creds/accessbox"
	"go.uber.org/zap"
)

type (
	// AccessBoxCache stores an access box by its key.
	AccessBoxCache struct {
		logger   *zap.Logger
		cache    gcache.Cache
		lifetime time.Duration
	}

	// Config stores expiration params for cache.
	Config struct {
		// Disabled forces each authentication to re-read the stored access box.
		Disabled bool
		Size     int
		Lifetime time.Duration
		Logger   *zap.Logger
	}
)

const (
	// DefaultAccessBoxCacheSize is a default maximum number of entries in cache.
	DefaultAccessBoxCacheSize = 100
	// DefaultAccessBoxCacheLifetime is a default lifetime of entries in cache.
	DefaultAccessBoxCacheLifetime = 10 * time.Minute
)

// DefaultAccessBoxConfig returns new default cache expiration values.
func DefaultAccessBoxConfig(logger *zap.Logger) *Config {
	return &Config{
		Size:     DefaultAccessBoxCacheSize,
		Lifetime: DefaultAccessBoxCacheLifetime,
		Logger:   logger,
	}
}

// NewAccessBoxCache creates an object of BucketCache.
func NewAccessBoxCache(config *Config) *AccessBoxCache {
	if config.Disabled {
		return &AccessBoxCache{}
	}
	gc := gcache.New(config.Size).LRU().Expiration(config.Lifetime).Build()

	return &AccessBoxCache{cache: gc, logger: config.Logger, lifetime: config.Lifetime}
}

// Get returns a cached object.
func (o *AccessBoxCache) Get(key string) *accessbox.Box {
	if o.cache == nil {
		return nil
	}
	entry, err := o.cache.Get(key)
	if err != nil {
		return nil
	}

	result, ok := entry.(*accessbox.Box)
	if !ok {
		o.logger.Warn("invalid cache entry type", zap.String("actual", fmt.Sprintf("%T", entry)),
			zap.String("expected", fmt.Sprintf("%T", result)))
		return nil
	}

	return result
}

// Put stores an object to cache.
func (o *AccessBoxCache) Put(key string, box *accessbox.Box) error {
	if o.cache == nil {
		return nil
	}
	return o.cache.Set(key, box)
}

// PutUntil stores an object in cache no later than until. It is useful for
// entries whose source has a fixed expiry, such as Access Box contract records.
// An already expired entry is deliberately not cached.
func (o *AccessBoxCache) PutUntil(key string, box *accessbox.Box, until time.Time) error {
	lifetime := min(time.Until(until), o.lifetime)
	if o.cache == nil || lifetime <= 0 {
		return nil
	}

	return o.cache.SetWithExpire(key, box, lifetime)
}
