package bulk

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	_bq "github.com/Trendyol/go-dcp-bq/bigquery"
	"github.com/Trendyol/go-dcp-bq/config"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/storage"
	"github.com/google/uuid"
)

const (
	mergeStorageNamespace     = "bigquery"
	mergeStateRetentionTTL    = 24 * time.Hour
	mergeLeaseOpTimeout       = 5 * time.Second
	mergeLeaseRetryMinBackoff = 100 * time.Millisecond
	mergeLeaseRetryMaxBackoff = 2 * time.Second
	minLeaseRenewInterval     = 50 * time.Millisecond
	maxFairnessExtraDelay     = 2 * time.Second
	maxPeerJitterDelay        = 500 * time.Millisecond
	maxPodIDPrefixRunes       = 64
	maxTransientStorageErrors = 3
)

// MergeState is stored in go-dcp's internal connector KV storage and watched by all pods
// targeting the same BigQuery table so scheduled MERGEs coordinate across horizontal replicas.
type MergeState struct {
	ProjectId           string    `json:"projectId"`
	DatasetId           string    `json:"datasetId"`
	TableId             string    `json:"tableId"`
	LastMergeAt         time.Time `json:"lastMergeAt"`
	LastMergedBy        string    `json:"lastMergedBy"`
	LastMergedRows      int       `json:"lastMergedRows,omitempty"`
	LastMergeDurationMs int64     `json:"lastMergeDurationMs,omitempty"`
	Revision            uint64    `json:"revision"`
}

// MergeStorageKeys returns the deterministic storage state key and lease key (within the
// "bigquery" storage namespace) for a given BigQuery target table identifier.
func MergeStorageKeys(target _bq.Identifier) (stateKey, lockKey string) {
	sum := sha256.Sum256([]byte(target.ProjectId + "\x00" + target.DatasetId + "\x00" + target.TableName))
	hash := hex.EncodeToString(sum[:16])
	return "merge/" + hash, "merge-lock/" + hash
}

func sanitizePodPrefix(raw string) string {
	var b strings.Builder
	count := 0
	for _, r := range strings.TrimSpace(raw) {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			continue
		}
		b.WriteRune(r)
		count++
		if count >= maxPodIDPrefixRunes {
			break
		}
	}
	return b.String()
}

func resolvePodID(explicit string) string {
	if cleaned := sanitizePodPrefix(explicit); cleaned != "" {
		return cleaned
	}
	prefix := sanitizePodPrefix(os.Getenv("POD_NAME"))
	if prefix == "" {
		if h, err := os.Hostname(); err == nil {
			prefix = sanitizePodPrefix(h)
		}
	}
	if prefix == "" {
		prefix = "pod"
	}
	return fmt.Sprintf("%s-%s", prefix, uuid.NewString()[:8])
}

func isStorageDegradeError(err error) bool {
	return errors.Is(err, storage.ErrDisabled) ||
		errors.Is(err, storage.ErrReadOnly) ||
		errors.Is(err, storage.ErrClosed) ||
		errors.Is(err, storage.ErrNotConnected) ||
		errors.Is(err, storage.ErrInvalidKey) ||
		errors.Is(err, storage.ErrInvalidNamespace) ||
		errors.Is(err, storage.ErrInvalidOption) ||
		errors.Is(err, storage.ErrValueTooLarge)
}

func randomDurationBetween(minD, maxD time.Duration) time.Duration {
	if maxD <= minD || maxD <= 0 {
		return max(minD, 0)
	}
	span := maxD - minD
	n, err := rand.Int(rand.Reader, big.NewInt(int64(span)+1))
	if err != nil {
		return minD + span/2
	}
	return minD + time.Duration(n.Int64())
}

type mergeCoordinator struct {
	store           storage.Storage
	leases          *storage.LeaseManager
	target          _bq.Identifier
	stateKey        string
	lockKey         string
	podID           string
	minInterval     time.Duration
	leaseTTL        time.Duration
	lockWaitTimeout time.Duration
	watchInterval   time.Duration
	nowFn           func() time.Time

	mu              sync.RWMutex
	lastState       MergeState
	lastObservedAt  time.Time
	hasState        bool
	watcher         storage.Watcher
	watchDone       chan struct{}
	stateChanged    chan struct{}
	stopCh          chan struct{}
	stopOnce        sync.Once
	watchActive     atomic.Bool
	fallbackLogged  atomic.Bool
	consecutiveErrs atomic.Int32
}

func newMergeCoordinator(
	rootStore storage.Storage,
	target _bq.Identifier,
	cfg config.MergeCoordination,
	podID string,
) (*mergeCoordinator, error) {
	if rootStore == nil || cfg.Disabled {
		return nil, nil
	}
	bqStore, err := rootStore.Namespace(mergeStorageNamespace)
	if err != nil {
		if isStorageDegradeError(err) {
			logger.Log.Warn("merge coordination storage disabled for this configuration; using local schedule",
				"target", target.ToTableId(),
				"error", config.SanitizeCredentialsInText(err.Error()))
			return nil, nil
		}
		return nil, fmt.Errorf("failed to create bigquery storage namespace: %w", err)
	}

	leaseTTL := cfg.LeaseTTL
	if leaseTTL <= 0 {
		leaseTTL = config.DefaultMergeCoordinationLeaseTTL
	}
	watchInterval := cfg.WatchInterval
	if watchInterval <= 0 {
		watchInterval = config.DefaultMergeCoordinationWatchInterval
	}
	lockWait := cfg.LockWaitTimeout
	if lockWait <= 0 {
		lockWait = config.DefaultQueryTimeout
	}

	stateKey, lockKey := MergeStorageKeys(target)
	return &mergeCoordinator{
		store:           bqStore,
		leases:          storage.NewLeaseManager(bqStore),
		target:          target,
		stateKey:        stateKey,
		lockKey:         lockKey,
		podID:           resolvePodID(podID),
		minInterval:     cfg.EffectiveMinInterval(),
		leaseTTL:        leaseTTL,
		lockWaitTimeout: lockWait,
		watchInterval:   watchInterval,
		nowFn:           time.Now,
		stateChanged:    make(chan struct{}, 1),
		stopCh:          make(chan struct{}),
	}, nil
}

func (c *mergeCoordinator) now() time.Time {
	if c != nil && c.nowFn != nil {
		return c.nowFn().UTC()
	}
	return time.Now().UTC()
}

func (c *mergeCoordinator) Start(ctx context.Context) {
	if c == nil {
		return
	}
	w, err := c.store.Watch(
		ctx,
		c.stateKey,
		storage.WithPollInterval(c.watchInterval),
		storage.WithEmitInitial(true),
	)
	if err != nil {
		c.logFallbackOnce("failed to start merge state watch; continuing with local schedule", err)
		return
	}

	done := make(chan struct{})
	c.mu.Lock()
	select {
	case <-c.stopCh:
		c.mu.Unlock()
		w.Close()
		return
	default:
		c.watcher = w
		c.watchDone = done
		c.watchActive.Store(true)
	}
	c.mu.Unlock()

	go c.runWatchLoop(w, done)
}

func (c *mergeCoordinator) runWatchLoop(w storage.Watcher, done chan struct{}) {
	defer close(done)
	defer c.watchActive.Store(false)

	for {
		select {
		case <-c.stopCh:
			return
		case ev, open := <-w.Events():
			if !open {
				return
			}
			if ev.Err != nil {
				logger.Log.Warn("merge coordination watch error",
					"target", c.target.ToTableId(),
					"error", config.SanitizeCredentialsInText(ev.Err.Error()))
				continue
			}
			if ev.Deleted || len(ev.Entry.Value) == 0 {
				continue
			}
			var st MergeState
			if err := json.Unmarshal(ev.Entry.Value, &st); err != nil {
				logger.Log.Warn("ignoring malformed merge coordination state",
					"target", c.target.ToTableId(),
					"error", err.Error())
				continue
			}
			c.observeState(st, false)
		}
	}
}

// observeState records a newer MergeState alongside the local observation timestamp so
// cooldown calculations can clamp remote future clock skew to at most one minInterval.
func (c *mergeCoordinator) observeState(st MergeState, localFallback bool) {
	observedAt := c.now()
	c.mu.Lock()
	updated := false
	if localFallback {
		// Keep Revision monotonic when KV persistence failed locally.
		if c.hasState && st.Revision < c.lastState.Revision {
			st.Revision = c.lastState.Revision
		}
		c.lastState = st
		c.lastObservedAt = observedAt
		c.hasState = true
		updated = true
	} else if !c.hasState || st.Revision > c.lastState.Revision {
		c.lastState = st
		c.lastObservedAt = observedAt
		c.hasState = true
		updated = true
	}
	c.mu.Unlock()

	if updated {
		select {
		case c.stateChanged <- struct{}{}:
		default:
		}
	}
}

func (c *mergeCoordinator) Stop() {
	if c == nil {
		return
	}
	c.stopOnce.Do(func() {
		close(c.stopCh)
		c.mu.Lock()
		w := c.watcher
		done := c.watchDone
		c.watcher = nil
		c.mu.Unlock()
		if w != nil {
			w.Close()
		}
		if done != nil {
			<-done
		}
	})
}

func (c *mergeCoordinator) LastState() (MergeState, bool) {
	if c == nil {
		return MergeState{}, false
	}
	c.mu.RLock()
	st, ok := c.lastState, c.hasState
	c.mu.RUnlock()
	return st, ok
}

func (c *mergeCoordinator) refreshState(ctx context.Context) error {
	if c == nil {
		return nil
	}
	opCtx, cancel := context.WithTimeout(ctx, mergeLeaseOpTimeout)
	defer cancel()
	st, _, exists, err := storage.GetJSON[MergeState](opCtx, c.store, c.stateKey)
	if err != nil {
		return err
	}
	if exists {
		c.observeState(st, false)
	}
	return nil
}

func (c *mergeCoordinator) refreshStateIfWatchInactive(ctx context.Context) {
	if c == nil || c.watchActive.Load() {
		return
	}
	_ = c.refreshState(ctx)
}

func (c *mergeCoordinator) cooldownRemaining() (wait time.Duration, lastWasSelf bool) {
	if c == nil || c.minInterval <= 0 {
		return 0, false
	}
	c.mu.RLock()
	st, observedAt, ok := c.lastState, c.lastObservedAt, c.hasState
	c.mu.RUnlock()
	if !ok || st.LastMergeAt.IsZero() {
		return 0, false
	}

	// Anchor any remote future clock skew at our local observation time so a skewed peer
	// can never defer healthy pods beyond one minInterval.
	effectiveAt := st.LastMergeAt
	if !observedAt.IsZero() && effectiveAt.After(observedAt) {
		effectiveAt = observedAt
	}

	elapsed := c.now().Sub(effectiveAt)
	if elapsed < 0 {
		elapsed = 0
	}
	if elapsed >= c.minInterval {
		return 0, st.LastMergedBy == c.podID
	}
	return c.minInterval - elapsed, st.LastMergedBy == c.podID
}

// nextCooldownDelay returns the wait duration before re-checking after a cooldown deferral.
// Peers that did NOT execute the last merge wake near the end of minInterval (with small jitter),
// while the pod that just merged yields slightly longer for natural round-robin fairness.
func (c *mergeCoordinator) nextCooldownDelay(remaining time.Duration, lastWasSelf bool) time.Duration {
	if lastWasSelf {
		extraMax := min(max(c.minInterval/4, 50*time.Millisecond), maxFairnessExtraDelay)
		extraMin := extraMax / 2
		return remaining + randomDurationBetween(extraMin, extraMax)
	}
	peerMax := min(max(c.minInterval/20, 10*time.Millisecond), maxPeerJitterDelay)
	return remaining + randomDurationBetween(0, peerMax)
}

// nextScheduledDelay computes the pod's next regular scheduled merge delay, preserving
// queryExecuteTickerDuration (base) while respecting any longer remaining cluster cooldown.
func (c *mergeCoordinator) nextScheduledDelay(base time.Duration) time.Duration {
	if c == nil {
		return jitteredBackoff(base)
	}
	rem, lastWasSelf := c.cooldownRemaining()
	if !lastWasSelf {
		c.mu.RLock()
		lastWasSelf = c.hasState && c.lastState.LastMergedBy == c.podID
		c.mu.RUnlock()
	}

	baseDelay := jitteredBackoff(base)
	if lastWasSelf {
		if spread := base / 5; spread > 0 {
			baseDelay = base + randomDurationBetween(spread/4, spread)
		}
	}
	if rem > 0 {
		return max(baseDelay, c.nextCooldownDelay(rem, lastWasSelf))
	}
	return baseDelay
}

func (c *mergeCoordinator) nextLockContentionDelay() time.Duration {
	base := min(max(c.watchInterval, mergeLeaseRetryMinBackoff), mergeLeaseRetryMaxBackoff)
	if c.minInterval > 0 && base > c.minInterval {
		base = c.minInterval
	}
	return jitteredBackoff(base)
}

func (c *mergeCoordinator) logFallbackOnce(msg string, err error) {
	if c.fallbackLogged.CompareAndSwap(false, true) {
		logger.Log.Warn(msg,
			"target", c.target.ToTableId(),
			"error", config.SanitizeCredentialsInText(err.Error()))
	}
}

func (c *mergeCoordinator) releaseHandleDetached(handle *storage.LeaseHandle) {
	if c == nil || handle == nil {
		return
	}
	relCtx, cancel := context.WithTimeout(context.Background(), mergeLeaseOpTimeout)
	defer cancel()
	if err := c.leases.Release(relCtx, handle); err != nil && !errors.Is(err, storage.ErrClosed) {
		logger.Log.Warn("failed to release merge coordination lease",
			"target", c.target.ToTableId(),
			"podId", c.podID,
			"error", config.SanitizeCredentialsInText(err.Error()))
	}
}

type activeMergeLease struct {
	coord     *mergeCoordinator
	mu        sync.Mutex
	handle    *storage.LeaseHandle
	renewStop chan struct{}
	renewDone chan struct{}
	finished  atomic.Bool
	lost      atomic.Bool
}

func (c *mergeCoordinator) startActiveLease(handle *storage.LeaseHandle) *activeMergeLease {
	l := &activeMergeLease{
		coord:     c,
		handle:    handle,
		renewStop: make(chan struct{}),
		renewDone: make(chan struct{}),
	}
	halfTTL := max(c.leaseTTL/2, time.Millisecond)
	interval := min(max(c.leaseTTL/3, minLeaseRenewInterval), halfTTL)
	go l.runRenewalLoop(interval)
	return l
}

func (l *activeMergeLease) IsLost() bool {
	return l != nil && l.lost.Load()
}

func (l *activeMergeLease) runRenewalLoop(interval time.Duration) {
	defer close(l.renewDone)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-l.renewStop:
			return
		case <-l.coord.stopCh:
			return
		case <-ticker.C:
			l.mu.Lock()
			cur := l.handle
			l.mu.Unlock()
			if cur == nil {
				return
			}
			opCtx, cancel := context.WithTimeout(context.Background(), min(mergeLeaseOpTimeout, l.coord.leaseTTL))
			renewed, err := l.coord.leases.Renew(opCtx, cur, l.coord.leaseTTL)
			cancel()
			if err != nil {
				logger.Log.Warn("failed to renew merge coordination lease",
					"target", l.coord.target.ToTableId(),
					"podId", l.coord.podID,
					"error", config.SanitizeCredentialsInText(err.Error()))
				if errors.Is(err, storage.ErrLeaseNotOwned) {
					l.lost.Store(true)
					l.mu.Lock()
					l.handle = nil
					l.mu.Unlock()
					return
				}
				if isStorageDegradeError(err) {
					return
				}
				continue
			}
			l.mu.Lock()
			l.handle = renewed
			l.mu.Unlock()
		}
	}
}

// Finish stops lease renewal, optionally persists the updated MergeState, and releases the lease
// using a short detached context so shutdown cancellation cannot leave a dangling lock.
func (l *activeMergeLease) Finish(merged bool, mergedRows int, mergeDur time.Duration) {
	if l == nil || !l.finished.CompareAndSwap(false, true) {
		return
	}
	close(l.renewStop)
	<-l.renewDone

	if merged {
		l.coord.recordMergeCompletion(mergedRows, mergeDur)
	}

	l.mu.Lock()
	cur := l.handle
	l.handle = nil
	l.mu.Unlock()
	if cur != nil {
		l.coord.releaseHandleDetached(cur)
	}
}

func (c *mergeCoordinator) recordMergeCompletion(mergedRows int, mergeDur time.Duration) {
	if c == nil {
		return
	}
	now := c.now()
	opCtx, cancel := context.WithTimeout(context.Background(), mergeLeaseOpTimeout)
	defer cancel()

	updated, _, err := storage.UpdateJSON(
		opCtx,
		c.store,
		c.stateKey,
		func(cur MergeState, _ bool) (MergeState, bool, error) {
			return MergeState{
				ProjectId:           c.target.ProjectId,
				DatasetId:           c.target.DatasetId,
				TableId:             c.target.TableName,
				LastMergeAt:         now,
				LastMergedBy:        c.podID,
				LastMergedRows:      mergedRows,
				LastMergeDurationMs: mergeDur.Milliseconds(),
				Revision:            cur.Revision + 1,
			}, true, nil
		},
		storage.WithTTL(mergeStateRetentionTTL),
	)
	if err != nil {
		if !isStorageDegradeError(err) {
			logger.Log.Warn("failed to persist merge coordination state",
				"target", c.target.ToTableId(),
				"error", config.SanitizeCredentialsInText(err.Error()))
		}
		// Still update local timestamp so this pod respects its own pacing.
		c.observeState(MergeState{
			ProjectId:           c.target.ProjectId,
			DatasetId:           c.target.DatasetId,
			TableId:             c.target.TableName,
			LastMergeAt:         now,
			LastMergedBy:        c.podID,
			LastMergedRows:      mergedRows,
			LastMergeDurationMs: mergeDur.Milliseconds(),
		}, true)
		return
	}
	c.observeState(updated, false)
}

func (c *mergeCoordinator) tryAcquireForScheduled(
	ctx context.Context,
) (lease *activeMergeLease, acquired, fallback bool, deferDelay time.Duration) {
	if c == nil {
		return nil, false, true, 0
	}
	opCtx, cancel := context.WithTimeout(ctx, mergeLeaseOpTimeout)
	defer cancel()

	handle, ok, err := c.leases.TryAcquire(opCtx, c.lockKey, c.podID, c.leaseTTL)
	if err != nil {
		if ctx.Err() != nil {
			return nil, false, false, 0
		}
		if errors.Is(err, storage.ErrMaxCASRetries) {
			return nil, false, false, c.nextLockContentionDelay()
		}
		if isStorageDegradeError(err) {
			c.logFallbackOnce("merge coordination storage unavailable; falling back to local merge", err)
			return nil, false, true, 0
		}
		if c.consecutiveErrs.Add(1) >= maxTransientStorageErrors {
			c.logFallbackOnce("merge coordination storage repeatedly failed; falling back to local merge", err)
			return nil, false, true, 0
		}
		logger.Log.Warn("transient error acquiring scheduled merge lease; deferring",
			"target", c.target.ToTableId(),
			"error", config.SanitizeCredentialsInText(err.Error()))
		return nil, false, false, c.nextLockContentionDelay()
	}
	c.consecutiveErrs.Store(0)
	if !ok {
		return nil, false, false, c.nextLockContentionDelay()
	}

	// Re-verify LastMergeAt authoritatively while holding the lease (before starting renewal)
	// so a laggy Watch poll can never allow a back-to-back scheduled MERGE inside minInterval.
	if c.minInterval > 0 {
		if refErr := c.refreshState(ctx); refErr != nil {
			c.releaseHandleDetached(handle)
			if ctx.Err() != nil {
				return nil, false, false, 0
			}
			return nil, false, false, c.nextLockContentionDelay()
		}
		if rem, lastWasSelf := c.cooldownRemaining(); rem > 0 {
			c.releaseHandleDetached(handle)
			return nil, false, false, c.nextCooldownDelay(rem, lastWasSelf)
		}
	}
	return c.startActiveLease(handle), true, false, 0
}

func (c *mergeCoordinator) acquireForMandatory(ctx context.Context) (lease *activeMergeLease, proceed bool) {
	if c == nil {
		return nil, true
	}
	select {
	case <-c.stopCh:
		return nil, true
	default:
	}
	// Drain any stale watch signal queued before this mandatory wait began.
	select {
	case <-c.stateChanged:
	default:
	}

	deadline := c.now().Add(c.lockWaitTimeout)
	backoff := mergeLeaseRetryMinBackoff
	transientErrs := 0

	for {
		if ctx.Err() != nil {
			return nil, false
		}
		remaining := deadline.Sub(c.now())
		if remaining <= 0 {
			logger.Log.Warn("timed out waiting for merge coordination lease; proceeding with BigQuery MERGE",
				"target", c.target.ToTableId(),
				"waitTimeout", c.lockWaitTimeout)
			return nil, true
		}

		opCtx, cancel := context.WithTimeout(ctx, min(remaining, mergeLeaseOpTimeout))
		handle, ok, err := c.leases.TryAcquire(opCtx, c.lockKey, c.podID, c.leaseTTL)
		cancel()
		if err == nil && ok {
			return c.startActiveLease(handle), true
		}
		if err != nil {
			if ctx.Err() != nil {
				return nil, false
			}
			if isStorageDegradeError(err) {
				c.logFallbackOnce("merge coordination storage unavailable; proceeding with local merge", err)
				return nil, true
			}
			if !errors.Is(err, storage.ErrMaxCASRetries) {
				transientErrs++
				if transientErrs >= maxTransientStorageErrors {
					logger.Log.Warn("merge coordination lease repeatedly failed; proceeding with local merge",
						"target", c.target.ToTableId(),
						"error", config.SanitizeCredentialsInText(err.Error()))
					return nil, true
				}
				logger.Log.Warn("transient error acquiring merge coordination lease; retrying",
					"target", c.target.ToTableId(),
					"error", config.SanitizeCredentialsInText(err.Error()))
			}
		} else {
			transientErrs = 0
		}

		waitDur := min(jitteredBackoff(backoff), deadline.Sub(c.now()))
		if waitDur <= 0 {
			continue
		}
		timer := time.NewTimer(waitDur)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, false
		case <-c.stopCh:
			timer.Stop()
			return nil, true
		case <-c.stateChanged:
			timer.Stop()
			backoff = mergeLeaseRetryMinBackoff
		case <-timer.C:
			backoff = min(backoff*2, mergeLeaseRetryMaxBackoff)
		}
	}
}
