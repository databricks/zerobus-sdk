package auth

import (
	"context"
	"crypto/sha256"
	"errors"
	"sync"
	"time"

	"github.com/databricks/zerobus-sdk/purego/internal/authctx"
)

// defaultRefreshBuffer is the lead time before a token's expiry at which the
// cache proactively re-mints; 5 minutes is the SDK-wide standard.
const defaultRefreshBuffer = 5 * time.Minute

// fetchedToken is the raw result of a mint: the token string plus its
// server-reported lifetime (nil when the OAuth server omits expires_in).
//
// receivedAt anchors the TTL to when the response was received, so slow
// post-mint work (e.g. a custom slog handler) can't inflate the cached
// lifetime. It is zero when the mint failed; the cache falls back to time.Now.
type fetchedToken struct {
	token      string
	expiresIn  *time.Duration
	receivedAt time.Time
}

func (f fetchedToken) expiredAt(now time.Time) bool {
	if f.expiresIn == nil || *f.expiresIn <= 0 {
		return false
	}
	receivedAt := f.receivedAt
	if receivedAt.IsZero() {
		receivedAt = now
	}
	return !now.Before(receivedAt.Add(*f.expiresIn))
}

func newExpiredOnArrivalError() *TokenError {
	return &TokenError{
		msg:       "minted token already expired on arrival",
		retryable: true,
	}
}

// mintReason is passed to the mint callback so it can distinguish a cold start
// from a proactive refresh from caching being off (e.g. for logging or metrics).
type mintReason int

const (
	mintReasonColdMiss      mintReason = iota // no usable entry in cache
	mintReasonRefresh                         // token is within the refresh buffer
	mintReasonCacheDisabled                   // caching is off, so every call mints
	mintReasonDirect                          // minted outside the cache via FetchToken
)

func (r mintReason) String() string {
	switch r {
	case mintReasonColdMiss:
		return "cold_miss"
	case mintReasonRefresh:
		return "refresh"
	case mintReasonCacheDisabled:
		return "cache_disabled"
	case mintReasonDirect:
		return "direct"
	default:
		return "unknown"
	}
}

// tokenKey identifies a cache entry. The client secret is stored as its
// SHA-256 digest so the raw credential is never kept in the map: distinct
// secrets still yield distinct keys, and a rotated secret gets a fresh entry.
//
// scope discriminates entries that share credentials and table but are not
// interchangeable — different workspace audience or different issuing UC
// endpoint. Composed by the provider; opaque to the cache.
type tokenKey struct {
	clientID     string
	secretDigest [sha256.Size]byte
	tableName    string
	scope        string
}

func newTokenKey(clientID, clientSecret, tableName, scope string) tokenKey {
	return tokenKey{
		clientID:     clientID,
		secretDigest: sha256.Sum256([]byte(clientSecret)),
		tableName:    tableName,
		scope:        scope,
	}
}

// cachedToken is one live entry in the cache. refreshAt is precomputed from the
// TTL and the cache's refresh buffer so needsRefresh is a plain timestamp
// comparison; it never sits after expiresAt.
type cachedToken struct {
	value     string
	expiresAt time.Time
	refreshAt time.Time
}

func (c *cachedToken) isExpired() bool {
	// Expired at or after expiresAt: at the exact instant the token is already
	// unusable, so treat it as expired rather than serving it.
	return !time.Now().Before(c.expiresAt)
}

// newCachedToken builds an entry for a token whose TTL started at mintedAt
// (response-receipt time). ttl must be positive.
//
// The effective refresh lead time is clamped to at most half the TTL: with the
// default 5-minute buffer a 10-minute token would otherwise be due for refresh
// the instant it is cached, collapsing to a re-mint on every call. Clamping
// guarantees at least ttl/2 of reuse before proactive refresh kicks in.
func newCachedToken(value string, ttl, refreshBuffer time.Duration, mintedAt time.Time) *cachedToken {
	if maxBuffer := ttl / 2; refreshBuffer > maxBuffer {
		refreshBuffer = maxBuffer
	}
	expiresAt := mintedAt.Add(ttl)
	return &cachedToken{
		value:     value,
		expiresAt: expiresAt,
		refreshAt: expiresAt.Add(-refreshBuffer),
	}
}

// Bounds of the wait before the next refresh after a failed one, as fractions
// of the refresh buffer, as in the Rust core's token cache: the normal wait,
// and a floor near expiry so the remaining/2 shrink does not reach zero.
const (
	maxRefreshBackoffFraction = 60
	minRefreshBackoffFraction = 300
)

// deferRefresh moves refreshAt after a failed refresh that fell back to this
// token, so the calls that follow reuse it instead of each asking a throttled
// or failing endpoint again. The wait is half the remaining validity, clamped
// to [refreshBuffer/300, refreshBuffer/60], or the endpoint's Retry-After hint
// when that is longer. It never passes expiresAt. The caller holds the entry
// lock.
func (c *cachedToken) deferRefresh(refreshBuffer time.Duration, err error) {
	now := time.Now()
	wait := min(max(c.expiresAt.Sub(now)/2, refreshBuffer/minRefreshBackoffFraction),
		refreshBuffer/maxRefreshBackoffFraction)
	var hinter interface{ RetryAfter() time.Duration }
	if errors.As(err, &hinter) {
		wait = max(wait, hinter.RetryAfter())
	}
	c.refreshAt = now.Add(wait)
	if c.refreshAt.After(c.expiresAt) {
		c.refreshAt = c.expiresAt
	}
}

// tokenCacheEntry is the per-key slot. Its mutex is held only for short state
// transitions, never across the mint call, so callers single-flight the mint
// yet each waiter can still abandon on its own context. Different keys never
// block each other.
type tokenCacheEntry struct {
	mu       sync.Mutex
	cached   *cachedToken // nil when no valid entry has been stored yet
	inflight *tokenFlight // non-nil while a mint is in progress
	minted   bool         // true after the first mint completes; guards pruning
	pruned   bool         // true once evicted from the map; caller must re-slot
}

// tokenFlight is a single in-progress mint. The leader records its resolved
// outcome (the same token or error it returns to its own caller) before closing
// done, so every waiter parked on the flight shares that outcome instead of
// re-minting — matching golang.org/x/sync/singleflight and bounding a failing
// token endpoint to one mint per burst rather than N serial attempts.
type tokenFlight struct {
	done  chan struct{} // closed when the mint completes
	token string        // resolved token (empty on error)
	err   error         // resolved error (nil on success)
	// leaderCanceled marks that the mint failed because the leader's own context
	// was cancelled (not the SDK budget), stamped from the live context since the
	// final error can't reveal a custom WithCancelCause cause on HTTP/1. Lets a
	// live-ctx waiter re-attempt instead of inheriting a cancel it never made.
	leaderCanceled bool
}

// tokenCache caches OAuth tokens per (clientID, secret, tableName, scope).
//
// It is safe for concurrent use. Construct one with [newTokenCache]; the
// methods do not guard against a nil receiver.
type tokenCache struct {
	mu            sync.Mutex
	entries       map[tokenKey]*tokenCacheEntry
	refreshBuffer time.Duration
	disabled      bool // when true, every getOrFetch mints without caching
}

// CacheOption configures a token cache at construction. See [CacheEnabled] and
// [CacheRefreshBuffer].
type CacheOption func(*tokenCache)

// CacheEnabled toggles token caching. When disabled, every token request mints
// a fresh token instead of consulting the cache. Caching is enabled by default.
func CacheEnabled(enabled bool) CacheOption {
	return func(c *tokenCache) { c.disabled = !enabled }
}

// CacheRefreshBuffer sets the lead time before a token's expiry at which it is
// proactively re-minted; it defaults to 5 minutes. A non-positive value is
// ignored so the default holds.
func CacheRefreshBuffer(d time.Duration) CacheOption {
	return func(c *tokenCache) {
		if d > 0 {
			c.refreshBuffer = d
		}
	}
}

func newTokenCache(opts ...CacheOption) *tokenCache {
	c := &tokenCache{
		entries:       make(map[tokenKey]*tokenCacheEntry),
		refreshBuffer: defaultRefreshBuffer,
	}
	for _, opt := range opts {
		opt(c)
	}
	return c
}

// getOrFetch returns a valid token for the given credentials and table, minting
// (via mint, bounded by ctx) only when the cache is empty or within the refresh
// window. A retryable refresh error falls back to the still-valid cached token;
// a non-retryable error propagates.
//
// mint runs at most once per key at a time; other callers wait for it and share
// the result, or return ctx.Err() if their own ctx expires while waiting. If the
// leader's mint fails because the leader's own context was cancelled, a waiter
// whose context is still live re-attempts (and usually mints for itself) rather
// than inheriting a cancellation it never requested.
func (c *tokenCache) getOrFetch(
	ctx context.Context,
	clientID, clientSecret, tableName, scope string,
	mint func(ctx context.Context, reason mintReason) (fetchedToken, error),
) (string, error) {
	if c.disabled {
		fetched, err := mint(ctx, mintReasonCacheDisabled)
		if err != nil {
			return "", err
		}
		if fetched.expiredAt(time.Now()) {
			return "", newExpiredOnArrivalError()
		}
		return fetched.token, nil
	}

	key := newTokenKey(clientID, clientSecret, tableName, scope)

	for {
		token, err, retry := c.tryGetOrFetch(ctx, key, mint)
		if retry {
			// Re-attempt. Either the leader we parked on failed because its own
			// ctx was cancelled while ours is still live (don't inherit a cancel we
			// never asked for), or our entry was pruned out from under us before we
			// could use it. Loop to re-slot and typically mint as the next leader.
			continue
		}
		return token, err
	}
}

// tryGetOrFetch makes one attempt to serve or mint a token for key. It returns
// retry == true when the caller should loop and re-attempt: either the entry it
// slotted was pruned before it could be used, or it parked on another
// goroutine's in-flight mint that failed due to that leader's context
// cancellation while the caller's own context is still live.
func (c *tokenCache) tryGetOrFetch(
	ctx context.Context,
	key tokenKey,
	mint func(ctx context.Context, reason mintReason) (fetchedToken, error),
) (string, error, bool) {
	entry := c.slot(key)

	entry.mu.Lock()

	// The entry was evicted by a concurrent prune between slot() releasing the
	// map lock and us acquiring entry.mu. It is no longer in the map, so a new
	// leader would attach to a stale slot while others attach to the replacement,
	// splitting the single-flight into two mints. Re-slot instead.
	if entry.pruned {
		entry.mu.Unlock()
		return "", nil, true
	}

	if entry.cached != nil && !c.needsRefresh(entry.cached) {
		token := entry.cached.value
		entry.mu.Unlock()
		return token, nil, false
	}

	// A mint is already in progress: wait for it (or our own ctx) and share the
	// leader's resolved outcome rather than launching a second mint. This bounds
	// a failing token endpoint to one mint per burst instead of N serial retries.
	if entry.inflight != nil {
		flight := entry.inflight
		entry.mu.Unlock()
		select {
		case <-flight.done:
			// The leader failed because its own caller cancelled: don't propagate
			// that to a live-ctx waiter, signal a re-attempt instead. A leader that
			// timed out on its own has leaderCanceled false, so waiters share that
			// one outcome rather than each re-minting (the point of single-flight).
			if flight.leaderCanceled && ctx.Err() == nil {
				return "", nil, true
			}
			return flight.token, flight.err, false
		case <-ctx.Done():
			return "", ctx.Err(), false
		}
	}

	// We are the leader: claim the mint. The reason is a refresh only when a
	// still-valid token is being re-minted early; an expired entry is a cold
	// miss operationally, not a refresh.
	reason := mintReasonColdMiss
	if entry.cached != nil && !entry.cached.isExpired() {
		reason = mintReasonRefresh
	}
	flight := &tokenFlight{done: make(chan struct{})}
	entry.inflight = flight
	entry.mu.Unlock()

	fetched, err := mint(ctx, reason)

	entry.mu.Lock()
	entry.inflight = nil
	entry.minted = true

	if err != nil {
		token, resErr := "", err
		if entry.cached != nil && !entry.cached.isExpired() && isRetryable(err) {
			// Proactive refresh failed transiently; serve the still-valid token.
			// Caller cancellation is non-retryable, so it propagates instead.
			token, resErr = entry.cached.value, nil
			entry.cached.deferRefresh(c.refreshBuffer, err)
		}
		// Publish to waiters: writes before close(done) happen-before <-done.
		// Cancellation provenance was captured before synchronous logging, while
		// the error and context still described the same event.
		var tokenErr *TokenError
		flight.token, flight.err = token, resErr
		flight.leaderCanceled = resErr != nil &&
			!isRetryable(resErr) &&
			errors.As(resErr, &tokenErr) &&
			tokenErr.callerCanceled
		close(flight.done)
		entry.mu.Unlock()
		return token, resErr, false
	}

	token := fetched.token

	// Anchor the TTL to response receipt so post-receipt work (e.g. a custom
	// logger) can't extend the cached lifetime. That same delay can consume a
	// short TTL entirely, so a token can arrive already expired.
	now := time.Now()
	mintedAt := fetched.receivedAt
	if mintedAt.IsZero() {
		mintedAt = now
	}
	usableTTL := fetched.expiresIn != nil && *fetched.expiresIn > 0
	alreadyExpired := fetched.expiredAt(now)
	keepExisting := entry.cached != nil && !entry.cached.isExpired()
	switch {
	case usableTTL && !alreadyExpired:
		entry.cached = newCachedToken(token, *fetched.expiresIn, c.refreshBuffer, mintedAt)
	case alreadyExpired && keepExisting:
		// Dead mint but a still-valid token is cached: serve the cached one so
		// the caller doesn't get a token we already know is expired.
		token = entry.cached.value
	case alreadyExpired:
		// Expired on arrival with nothing valid to fall back on: don't hand the
		// caller a token we already know is dead behind a nil error — it would
		// surface later as an opaque server-side auth rejection. Fail here, where
		// the cause is known. Retryable, since the next cold mint may succeed.
		entry.cached = nil
		err := newExpiredOnArrivalError()
		flight.token, flight.err = "", err
		close(flight.done)
		entry.mu.Unlock()
		return "", err, false
	case !keepExisting:
		entry.cached = nil
	}
	// !usableTTL with a live cache: return the fresh token as-is, keep the cache.
	flight.token, flight.err = token, nil
	close(flight.done)
	entry.mu.Unlock()

	return token, nil, false
}

// isContextError reports whether err is (or wraps) a standard context cancel or
// deadline. It sees only the standard sentinels, not a custom WithTimeoutCause /
// WithCancelCause cause, so use it only where ctx is known live (to spot a
// client/transport timeout). To tell caller cancel from the SDK budget, use
// [isCallerCancellation], which reads the context instead.
func isContextError(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

// isCallerCancellation reports whether ctx finished because the caller stopped,
// as opposed to the SDK's own header-resolution budget (which stays retryable).
//
// Provenance comes from context.Cause, not the error's shape: on HTTP/1 the
// transport wraps a custom cause into the error, so a shape check misses the
// budget. The budget (authctx.ErrHeadersBudgetExceeded) is the one non-caller
// cause; everything else is the caller stopping.
func isCallerCancellation(ctx context.Context) bool {
	if ctx.Err() == nil {
		return false
	}
	return context.Cause(ctx) != authctx.ErrHeadersBudgetExceeded
}

// invalidate drops the cached token for the given credentials, table, and
// scope. The next getOrFetch call will re-mint from scratch.
func (c *tokenCache) invalidate(clientID, clientSecret, tableName, scope string) {
	c.invalidateIf(clientID, clientSecret, tableName, scope, func(*cachedToken) bool { return true })
}

// invalidateToken drops the cached token for the given credentials, table, and
// scope only while the cached token equals token. A caller whose token was
// rejected uses this so a newer token that a concurrent mint already cached
// survives.
func (c *tokenCache) invalidateToken(clientID, clientSecret, tableName, scope, token string) {
	c.invalidateIf(clientID, clientSecret, tableName, scope, func(cached *cachedToken) bool {
		return cached.value == token
	})
}

// invalidateIf clears the cached token for the key when drop reports true for
// it. An absent or empty entry is left alone.
func (c *tokenCache) invalidateIf(clientID, clientSecret, tableName, scope string, drop func(*cachedToken) bool) {
	key := newTokenKey(clientID, clientSecret, tableName, scope)

	c.mu.Lock()
	entry, ok := c.entries[key]
	c.mu.Unlock()

	if !ok {
		return
	}
	entry.mu.Lock()
	// If the entry was pruned between the map read and this lock, it is detached:
	// a fresh entry (with no cached token) already replaced it in the map, so
	// clearing this stale one would be a silent no-op on the live entry. The
	// replacement starts empty, so no re-invalidation is needed.
	if !entry.pruned && entry.cached != nil && drop(entry.cached) {
		entry.cached = nil
	}
	entry.mu.Unlock()
}

// slot returns the per-key entry, creating it on first access. The outer lock
// is held only for the map lookup/insert, keeping contention off the hot path.
func (c *tokenCache) slot(key tokenKey) *tokenCacheEntry {
	c.mu.Lock()
	defer c.mu.Unlock()

	if e, ok := c.entries[key]; ok {
		return e
	}
	// Sweep expired entries on a miss to prevent unbounded map growth in
	// clients that ingest into many tables over the lifetime of one process.
	c.pruneExpiredLocked()
	e := &tokenCacheEntry{}
	c.entries[key] = e
	return e
}

// pruneExpiredLocked drops cache entries whose token is fully expired and that
// have no mint in progress. Must be called with c.mu held.
//
// Only entries that have completed at least one mint (minted == true) are
// eligible for eviction: a freshly created entry (minted == false) could still
// have a goroutine racing to acquire entry.mu and become its first leader.
// Evicting it would cause a second entry to be created for the same key,
// briefly duplicating a mint. The minted flag closes that window.
func (c *tokenCache) pruneExpiredLocked() {
	for k, e := range c.entries {
		if e.mu.TryLock() {
			// Never evict a mint in flight, and never evict an entry whose first
			// mint has not yet completed — its leader writes back to this entry.
			pruneable := e.minted && e.inflight == nil && (e.cached == nil || e.cached.isExpired())
			if pruneable {
				// Mark before deleting: a caller that already holds a pointer to
				// this entry (returned by slot() before it locked entry.mu) sees
				// pruned and re-slots instead of minting against a detached entry.
				e.pruned = true
			}
			e.mu.Unlock()
			if pruneable {
				delete(c.entries, k)
			}
		}
		// A locked entry is mid-transition; leave it alone.
	}
}

func (c *tokenCache) needsRefresh(cached *cachedToken) bool {
	return time.Now().After(cached.refreshAt)
}

// isRetryable reports whether the error tree holds a retryable [retryableError],
// walking both single- and multi-error (errors.Join) unwrap chains. A
// retryableError that reports IsRetryable() == false does not short-circuit the
// walk: a wrapper may deny retry while wrapping a retryable cause, so we keep
// unwrapping until we either find a retryable node or exhaust the tree.
func isRetryable(err error) bool {
	for err != nil {
		if re, ok := err.(retryableError); ok && re.IsRetryable() {
			return true
		}
		switch x := err.(type) {
		case interface{ Unwrap() error }:
			err = x.Unwrap()
		case interface{ Unwrap() []error }:
			for _, e := range x.Unwrap() {
				if isRetryable(e) {
					return true
				}
			}
			return false
		default:
			return false
		}
	}
	return false
}

// retryableError is implemented by errors from the mint path that are safe to
// suppress when a cached token is still valid.
type retryableError interface {
	IsRetryable() bool
}
