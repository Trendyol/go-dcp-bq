package bulk

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	_bq "github.com/Trendyol/go-dcp-bq/bigquery"
	"github.com/Trendyol/go-dcp-bq/config"
	dcpConfig "github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newCoordinatedMergeConfig(ticker, minInterval, leaseTTL, lockWait, watchInterval time.Duration, threshold int) *config.Connector {
	return &config.Connector{
		BigQuery: config.BigQuery{
			ProjectId:    "proj-1",
			DatasetId:    "ds_1",
			TableId:      "tbl_shared",
			WriteMode:    config.WriteModeMerge,
			QueryTimeout: 10 * time.Second,
			Bulk: config.BulkConfiguration{
				MaxBatchSize:               100,
				MaxBufferSize:              100,
				MaxConcurrentInserts:       2,
				QueryExecuteTickerDuration: ticker,
				QueryExecuteThresholdCount: threshold,
				MergeCoordination: config.MergeCoordination{
					MinInterval:     minInterval,
					LeaseTTL:        leaseTTL,
					LockWaitTimeout: lockWait,
					WatchInterval:   watchInterval,
				},
			},
			RetryPolicy: config.RetryPolicy{MaxRetries: -1},
		},
	}
}

func submitMergeRow(b *Bulk, key string, acked *atomic.Int32) {
	b.ProcessBatch(
		1,
		func(_ int) (time.Time, []_bq.Row) {
			return time.Now(), []_bq.Row{{
				Key:           key,
				Data:          map[string]any{config.CBKey: key, "name": "val-" + key},
				OperationType: _bq.OperationUpsert,
				InsertID:      key + ":1",
			}}
		},
		func() {
			if acked != nil {
				acked.Add(1)
			}
		},
		func() {},
	)
}

func recordMaxInFlight(inFlight, maxConcurrent *atomic.Int32) {
	cur := inFlight.Add(1)
	for {
		prev := maxConcurrent.Load()
		if cur <= prev || maxConcurrent.CompareAndSwap(prev, cur) {
			return
		}
	}
}

func TestMergeCoordination_MultiPodSerializationAndSharedStateWatch(t *testing.T) {
	mem := storage.NewMemoryStorage()
	defer mem.Close()

	var (
		inFlight      atomic.Int32
		maxConcurrent atomic.Int32
		totalMerges   atomic.Int32
	)
	newSlowClient := func() *mockBQClient {
		mc := newMockBQClient()
		mc.queryFn = func(_ context.Context, _ string) error {
			recordMaxInFlight(&inFlight, &maxConcurrent)
			time.Sleep(80 * time.Millisecond)
			inFlight.Add(-1)
			totalMerges.Add(1)
			return nil
		}
		return mc
	}

	cfg := newCoordinatedMergeConfig(
		5*time.Second,
		200*time.Millisecond,
		5*time.Second,
		5*time.Second,
		50*time.Millisecond,
		1,
	)

	pod1, err := NewWithOptions(cfg, func() {}, Options{
		Client:  newSlowClient(),
		Storage: mem,
		PodID:   "pod-1",
	})
	require.NoError(t, err)
	defer func() { _ = pod1.Close() }()

	pod2, err := NewWithOptions(cfg, func() {}, Options{
		Client:  newSlowClient(),
		Storage: mem,
		PodID:   "pod-2",
	})
	require.NoError(t, err)
	defer func() { _ = pod2.Close() }()

	pod1.StartBulk()
	pod2.StartBulk()

	var ack1, ack2 atomic.Int32
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		submitMergeRow(pod1, "k1", &ack1)
	}()
	go func() {
		defer wg.Done()
		submitMergeRow(pod2, "k2", &ack2)
	}()
	wg.Wait()

	assert.Equal(t, int32(1), maxConcurrent.Load(), "distributed lease must serialize concurrent BigQuery MERGEs across pods")
	assert.Equal(t, int32(2), totalMerges.Load())
	assert.Equal(t, int32(1), ack1.Load())
	assert.Equal(t, int32(1), ack2.Load())

	require.Eventually(t, func() bool {
		st1, ok1 := pod1.LastMergeState()
		st2, ok2 := pod2.LastMergeState()
		return ok1 && ok2 && st1.Revision == 2 && st2.Revision == 2 &&
			!st1.LastMergeAt.IsZero() && st1.TableId == "tbl_shared"
	}, 2*time.Second, 20*time.Millisecond)

	require.NoError(t, pod1.Close())
	require.NoError(t, pod2.Close())
	assert.Equal(t, int64(0), mem.SnapshotMetrics().ActiveWatchers, "Close must stop all storage watchers")
}

func TestMergeCoordination_ScheduledCooldownPacingAndRoundRobin(t *testing.T) {
	mem := storage.NewMemoryStorage()
	defer mem.Close()

	var (
		mu         sync.Mutex
		mergeOrder []string
		mergeTimes []time.Time
	)
	makeClient := func(pod string) *mockBQClient {
		mc := newMockBQClient()
		mc.queryFn = func(_ context.Context, _ string) error {
			mu.Lock()
			mergeOrder = append(mergeOrder, pod)
			mergeTimes = append(mergeTimes, time.Now())
			mu.Unlock()
			return nil
		}
		return mc
	}

	cfg := newCoordinatedMergeConfig(
		60*time.Millisecond,
		220*time.Millisecond,
		5*time.Second,
		2*time.Second,
		50*time.Millisecond,
		1000,
	)

	pod1, err := NewWithOptions(cfg, func() {}, Options{
		Client:  makeClient("pod-1"),
		Storage: mem,
		PodID:   "pod-1",
	})
	require.NoError(t, err)
	defer func() { _ = pod1.Close() }()

	pod2, err := NewWithOptions(cfg, func() {}, Options{
		Client:  makeClient("pod-2"),
		Storage: mem,
		PodID:   "pod-2",
	})
	require.NoError(t, err)
	defer func() { _ = pod2.Close() }()

	pod1.StartBulk()
	pod2.StartBulk()

	var ack1, ack2 atomic.Int32
	submitMergeRow(pod1, "p1-doc", &ack1)
	submitMergeRow(pod2, "p2-doc", &ack2)

	require.Eventually(t, func() bool {
		return ack1.Load() == 1 && ack2.Load() == 1
	}, 3*time.Second, 20*time.Millisecond)

	mu.Lock()
	require.Len(t, mergeOrder, 2)
	assert.NotEqual(t, mergeOrder[0], mergeOrder[1], "both pods must execute their scheduled merges")
	gap := mergeTimes[1].Sub(mergeTimes[0])
	mu.Unlock()

	assert.GreaterOrEqual(t, gap, 180*time.Millisecond, "second pod's scheduled MERGE should respect cluster minInterval pacing")
}

func TestMergeCoordination_MinIntervalSmallerThanTickerPreservesTicker(t *testing.T) {
	mem := storage.NewMemoryStorage()
	defer mem.Close()

	now := time.Date(2026, 12, 13, 21, 0, 0, 0, time.UTC)
	coord, err := newMergeCoordinator(mem, *_bq.NewIdentifier("p", "d", "t"), config.MergeCoordination{
		MinInterval: 10 * time.Second,
		LeaseTTL:    time.Minute,
	}, "pod-1")
	require.NoError(t, err)
	coord.nowFn = func() time.Time { return now }

	// Pod-1 just merged; next scheduled delay for base=60s must stay >= 60s, not collapse to 10s.
	coord.observeState(MergeState{
		LastMergeAt:  now,
		LastMergedBy: "pod-1",
		Revision:     1,
	}, false)

	for range 10 {
		delay := coord.nextScheduledDelay(60 * time.Second)
		assert.GreaterOrEqual(t, delay, 60*time.Second, "nextScheduledDelay must not collapse queryExecuteTickerDuration down to minInterval")
		assert.LessOrEqual(t, delay, 75*time.Second)
	}
}

func TestMergeCoordination_LongRunningMergeRenewsLease(t *testing.T) {
	mem := storage.NewMemoryStorage()
	defer mem.Close()

	bqNS, err := mem.Namespace(mergeStorageNamespace)
	require.NoError(t, err)
	target := *_bq.NewIdentifier("proj-1", "ds_1", "tbl_shared")
	_, lockKey := MergeStorageKeys(target)
	lm := storage.NewLeaseManager(bqNS)

	var (
		inFlight      atomic.Int32
		maxConcurrent atomic.Int32
		pod1Started   = make(chan struct{})
		releasePod1   = make(chan struct{})
	)

	mc1 := newMockBQClient()
	mc1.queryFn = func(_ context.Context, _ string) error {
		recordMaxInFlight(&inFlight, &maxConcurrent)
		close(pod1Started)
		<-releasePod1
		inFlight.Add(-1)
		return nil
	}

	mc2 := newMockBQClient()
	mc2.queryFn = func(_ context.Context, _ string) error {
		recordMaxInFlight(&inFlight, &maxConcurrent)
		time.Sleep(20 * time.Millisecond)
		inFlight.Add(-1)
		return nil
	}

	cfg := newCoordinatedMergeConfig(
		5*time.Second,
		-1, // lease-only mode (no cooldown)
		300*time.Millisecond,
		5*time.Second,
		50*time.Millisecond,
		1,
	)

	pod1, err := NewWithOptions(cfg, func() {}, Options{Client: mc1, Storage: mem, PodID: "pod-1"})
	require.NoError(t, err)
	defer func() { _ = pod1.Close() }()

	pod2, err := NewWithOptions(cfg, func() {}, Options{Client: mc2, Storage: mem, PodID: "pod-2"})
	require.NoError(t, err)
	defer func() { _ = pod2.Close() }()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		submitMergeRow(pod1, "slow-doc", nil)
	}()

	<-pod1Started
	recInitial, _, exists, err := lm.Inspect(context.Background(), lockKey)
	require.NoError(t, err)
	require.True(t, exists)
	initialExpiry := recInitial.ExpiresAt

	// Wait deterministically until renewal extends ExpiresAt past the initial lease window.
	require.Eventually(t, func() bool {
		rec, _, ok, iErr := lm.Inspect(context.Background(), lockKey)
		return iErr == nil && ok && !rec.Released && rec.ExpiresAt.After(initialExpiry)
	}, 2*time.Second, 20*time.Millisecond, "background renewal must extend lease ExpiresAt")

	// Start pod-2 while pod-1 holds the renewed lease; pod-2 must wait until pod-1 finishes.
	go func() {
		defer wg.Done()
		submitMergeRow(pod2, "waiter-doc", nil)
	}()

	time.Sleep(150 * time.Millisecond)
	assert.Equal(t, int32(1), inFlight.Load(), "pod-2 must not overlap while pod-1 holds renewed lease")
	close(releasePod1)
	wg.Wait()

	assert.Equal(t, int32(1), maxConcurrent.Load(), "lease renewal must keep pod-2 out until pod-1 finishes")
}

func TestMergeCoordination_SamePodConcurrencyAndCancelSafety(t *testing.T) {
	t.Run("same pod threshold and scheduled merge never steal own lease", func(t *testing.T) {
		mem := storage.NewMemoryStorage()
		defer mem.Close()

		var inFlight, maxConcurrent atomic.Int32
		mc := newMockBQClient()
		mc.queryFn = func(_ context.Context, _ string) error {
			recordMaxInFlight(&inFlight, &maxConcurrent)
			time.Sleep(60 * time.Millisecond)
			inFlight.Add(-1)
			return nil
		}

		cfg := newCoordinatedMergeConfig(50*time.Millisecond, -1, time.Second, 2*time.Second, 50*time.Millisecond, 1)
		b, err := NewWithOptions(cfg, func() {}, Options{Client: mc, Storage: mem, PodID: "same-pod"})
		require.NoError(t, err)
		defer func() { _ = b.Close() }()

		b.StartBulk()
		var wg sync.WaitGroup
		for i := range 6 {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				submitMergeRow(b, "k-"+string(rune('a'+idx)), nil)
			}(i)
		}
		wg.Wait()
		assert.Equal(t, int32(1), maxConcurrent.Load())
	})

	t.Run("Bulk.Cancel immediately unblocks mandatory lease wait and StartBulk after Close is safe", func(t *testing.T) {
		mem := storage.NewMemoryStorage()
		defer mem.Close()

		bqNS, err := mem.Namespace(mergeStorageNamespace)
		require.NoError(t, err)
		_, lockKey := MergeStorageKeys(*_bq.NewIdentifier("proj-1", "ds_1", "tbl_shared"))
		lm := storage.NewLeaseManager(bqNS)
		_, won, err := lm.TryAcquire(context.Background(), lockKey, "holder", time.Minute)
		require.NoError(t, err)
		require.True(t, won)

		cfg := newCoordinatedMergeConfig(time.Second, time.Second, time.Minute, 30*time.Second, 50*time.Millisecond, 100)
		b, err := NewWithOptions(cfg, func() {}, Options{Client: newMockBQClient(), Storage: mem, PodID: "waiter"})
		require.NoError(t, err)
		submitMergeRow(b, "k1", nil)

		done := make(chan error, 1)
		go func() {
			done <- b.executeMandatoryMerge()
		}()

		time.Sleep(80 * time.Millisecond)
		b.Cancel()

		select {
		case mErr := <-done:
			assert.ErrorIs(t, mErr, context.Canceled)
		case <-time.After(2 * time.Second):
			t.Fatal("Bulk.Cancel did not unblock acquireForMandatory")
		}

		require.NoError(t, b.Close())
		// Post-Close StartBulk must be a clean no-op with no panic and 0 watchers.
		b.StartBulk()
		assert.Equal(t, int64(0), mem.SnapshotMetrics().ActiveWatchers)
	})
}

type failingStorage struct {
	storage.Storage
	getErr    error
	updateErr error
	nsErr     error
}

func (f failingStorage) Namespace(ns string) (storage.Storage, error) {
	if f.nsErr != nil {
		return nil, f.nsErr
	}
	if f.Storage == nil {
		return f, nil
	}
	child, err := f.Storage.Namespace(ns)
	if err != nil {
		return nil, err
	}
	return failingStorage{Storage: child, getErr: f.getErr, updateErr: f.updateErr}, nil
}

func (f failingStorage) Get(ctx context.Context, key string) (*storage.Entry, error) {
	if f.getErr != nil {
		return nil, f.getErr
	}
	return f.Storage.Get(ctx, key)
}

func (f failingStorage) Update(ctx context.Context, key string, fn storage.UpdateFunc, opts ...storage.WriteOption) (*storage.Entry, error) {
	if f.updateErr != nil {
		return nil, f.updateErr
	}
	return f.Storage.Update(ctx, key, fn, opts...)
}

func TestMergeCoordination_ClockSkewErrorsAndGracefulDegradation(t *testing.T) {
	t.Run("clock skew bounded to one minInterval and healed by next merge", func(t *testing.T) {
		mem := storage.NewMemoryStorage()
		defer mem.Close()

		var clockMu sync.Mutex
		now := time.Date(2026, 12, 13, 21, 0, 0, 0, time.UTC)
		clock := func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			return now
		}

		target := *_bq.NewIdentifier("p", "d", "t")
		coord, err := newMergeCoordinator(mem, target, config.MergeCoordination{
			MinInterval: 30 * time.Second,
			LeaseTTL:    time.Minute,
		}, "pod-a")
		require.NoError(t, err)
		coord.nowFn = clock

		// Remote peer clock is +1 hour ahead.
		bqNS, err := mem.Namespace(mergeStorageNamespace)
		require.NoError(t, err)
		stateKey, _ := MergeStorageKeys(target)
		_, err = storage.SetJSON(context.Background(), bqNS, stateKey, MergeState{
			ProjectId:    "p",
			DatasetId:    "d",
			TableId:      "t",
			LastMergeAt:  now.Add(time.Hour),
			LastMergedBy: "skewed-pod",
			Revision:     1,
		})
		require.NoError(t, err)
		require.NoError(t, coord.refreshState(context.Background()))

		rem, lastWasSelf := coord.cooldownRemaining()
		assert.Equal(t, 30*time.Second, rem)
		assert.False(t, lastWasSelf)

		// Advancing local clock past one minInterval must clear cooldown (not wait 1 hour!).
		clockMu.Lock()
		now = now.Add(31 * time.Second)
		clockMu.Unlock()
		rem, _ = coord.cooldownRemaining()
		assert.Equal(t, time.Duration(0), rem, "skewed remote peer must never defer beyond one minInterval")

		// Healthy pod recording completion must heal the poisoned future LastMergeAt rather than copying it forward.
		coord.recordMergeCompletion(10, 50*time.Millisecond)
		st, ok := coord.LastState()
		require.True(t, ok)
		assert.Equal(t, uint64(2), st.Revision)
		assert.Equal(t, clock(), st.LastMergeAt, "healthy merge must heal poisoned future LastMergeAt")
	})

	t.Run("ErrMaxCASRetries contends cleanly while permanent ErrInvalidKey degrades immediately", func(t *testing.T) {
		casContend := failingStorage{Storage: storage.NewMemoryStorage(), updateErr: storage.ErrMaxCASRetries}
		coordCAS, err := newMergeCoordinator(casContend, *_bq.NewIdentifier("p", "d", "t"), config.MergeCoordination{
			MinInterval: time.Second,
			LeaseTTL:    time.Minute,
		}, "pod-cas")
		require.NoError(t, err)
		lease, acquired, fallback, delay := coordCAS.tryAcquireForScheduled(context.Background())
		assert.Nil(t, lease)
		assert.False(t, acquired)
		assert.False(t, fallback, "ErrMaxCASRetries must defer as contention, not bypass lease")
		assert.Greater(t, delay, time.Duration(0))

		// Permanent ErrInvalidKey degrades immediately in acquireForMandatory (does NOT stall for 5m).
		badKeyStore := failingStorage{Storage: storage.NewMemoryStorage(), updateErr: storage.ErrInvalidKey}
		coordBadKey, err := newMergeCoordinator(badKeyStore, *_bq.NewIdentifier("p", "d", "t"), config.MergeCoordination{
			MinInterval:     time.Second,
			LeaseTTL:        time.Minute,
			LockWaitTimeout: 5 * time.Minute,
		}, "pod-badkey")
		require.NoError(t, err)
		start := time.Now()
		mLease, proceed := coordBadKey.acquireForMandatory(context.Background())
		assert.Nil(t, mLease)
		assert.True(t, proceed)
		assert.Less(t, time.Since(start), time.Second, "permanent ErrInvalidKey must degrade immediately")

		// ErrInvalidNamespace during newMergeCoordinator degrades gracefully to nil coordinator.
		badNSStore := failingStorage{nsErr: storage.ErrInvalidNamespace}
		coordBadNS, err := newMergeCoordinator(badNSStore, *_bq.NewIdentifier("p", "d", "t"), config.MergeCoordination{}, "pod-ns")
		require.NoError(t, err)
		assert.Nil(t, coordBadNS)
	})

	t.Run("failed merge releases lease without advancing LastMergeAt", func(t *testing.T) {
		mem := storage.NewMemoryStorage()
		defer mem.Close()

		mc := newMockBQClient()
		mc.queryFn = func(_ context.Context, _ string) error {
			return errors.New("syntax error in merge")
		}
		cfg := newCoordinatedMergeConfig(5*time.Second, time.Minute, time.Minute, time.Second, 50*time.Millisecond, 100)
		b, err := NewWithOptions(cfg, func() {}, Options{Client: mc, Storage: mem, PodID: "pod-err"})
		require.NoError(t, err)
		defer func() { _ = b.Close() }()

		submitMergeRow(b, "k1", nil)
		mergeErr := b.executeMandatoryMerge()
		require.Error(t, mergeErr)

		_, ok := b.LastMergeState()
		assert.False(t, ok, "failed merge must not advance LastMergeAt")

		bqNS, err := mem.Namespace(mergeStorageNamespace)
		require.NoError(t, err)
		_, lockKey := MergeStorageKeys(b.targetTable)
		lm := storage.NewLeaseManager(bqNS)
		h, acquired, err := lm.TryAcquire(context.Background(), lockKey, "pod-next", time.Minute)
		require.NoError(t, err)
		assert.True(t, acquired)
		require.NoError(t, lm.Release(context.Background(), h))
	})

	t.Run("read-only and closed storage degrade gracefully to local merge", func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			store *storage.MemoryStorage
			close bool
		}{
			{name: "read-only storage", store: storage.NewMemoryStorage(storage.WithMemoryReadOnly(true))},
			{name: "closed storage", store: storage.NewMemoryStorage(), close: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				defer tc.store.Close()
				if tc.close {
					tc.store.Close()
				}
				mc := newMockBQClient()
				cfg := newCoordinatedMergeConfig(5*time.Second, time.Second, time.Minute, time.Second, 50*time.Millisecond, 1)
				b, err := NewWithOptions(cfg, func() {}, Options{Client: mc, Storage: tc.store, PodID: "pod-ro"})
				require.NoError(t, err)
				defer func() { _ = b.Close() }()

				b.StartBulk()
				var acked atomic.Int32
				submitMergeRow(b, "k-degrade", &acked)
				assert.Equal(t, int32(1), acked.Load())
				assert.Equal(t, uint64(1), b.SnapshotMetrics().MergeQueriesSuccess)
			})
		}
	})

	t.Run("lockWaitTimeout falls back rather than deadlocking", func(t *testing.T) {
		mem := storage.NewMemoryStorage()
		defer mem.Close()

		bqNS, err := mem.Namespace(mergeStorageNamespace)
		require.NoError(t, err)
		target := *_bq.NewIdentifier("proj-1", "ds_1", "tbl_shared")
		_, lockKey := MergeStorageKeys(target)
		lm := storage.NewLeaseManager(bqNS)
		_, won, err := lm.TryAcquire(context.Background(), lockKey, "stuck-owner", time.Minute)
		require.NoError(t, err)
		require.True(t, won)

		mc := newMockBQClient()
		cfg := newCoordinatedMergeConfig(5*time.Second, time.Second, time.Minute, 120*time.Millisecond, 50*time.Millisecond, 1)
		b, err := NewWithOptions(cfg, func() {}, Options{Client: mc, Storage: mem, PodID: "pod-1"})
		require.NoError(t, err)
		defer func() { _ = b.Close() }()

		var acked atomic.Int32
		submitMergeRow(b, "k-timeout", &acked)
		assert.Equal(t, int32(1), acked.Load())
		assert.Equal(t, uint64(1), b.SnapshotMetrics().MergeQueriesSuccess)
	})

	t.Run("disabled coordination, disabled storage, append mode, keys and podID", func(t *testing.T) {
		mem := storage.NewMemoryStorage()
		defer mem.Close()

		cfgAppend := newCoordinatedMergeConfig(time.Second, time.Second, time.Minute, time.Second, 50*time.Millisecond, 10)
		cfgAppend.BigQuery.WriteMode = config.WriteModeAppend
		bAppend, err := NewWithOptions(cfgAppend, func() {}, Options{Client: newMockBQClient(), Storage: mem})
		require.NoError(t, err)
		assert.Nil(t, bAppend.coordinator)
		require.NoError(t, bAppend.Close())

		cfgDisCoord := newCoordinatedMergeConfig(time.Second, time.Second, time.Minute, time.Second, 50*time.Millisecond, 10)
		cfgDisCoord.BigQuery.Bulk.MergeCoordination.Disabled = true
		bDisCoord, err := NewWithOptions(cfgDisCoord, func() {}, Options{Client: newMockBQClient(), Storage: mem})
		require.NoError(t, err)
		assert.Nil(t, bDisCoord.coordinator)
		require.NoError(t, bDisCoord.Close())

		cfgDisStore := newCoordinatedMergeConfig(time.Second, time.Second, time.Minute, time.Second, 50*time.Millisecond, 10)
		cfgDisStore.Dcp.Storage = dcpConfig.Storage{Disabled: true}
		bDisStore, err := NewWithOptions(cfgDisStore, func() {}, Options{Client: newMockBQClient(), Storage: mem})
		require.NoError(t, err)
		assert.Nil(t, bDisStore.coordinator)
		require.NoError(t, bDisStore.Close())

		// Key uniqueness and BuildFullKey compatibility.
		sk1, lk1 := MergeStorageKeys(*_bq.NewIdentifier("p1", "d1", "t1"))
		sk2, lk2 := MergeStorageKeys(*_bq.NewIdentifier("p1", "d1", "t2"))
		assert.NotEqual(t, sk1, sk2)
		assert.NotEqual(t, lk1, lk2)
		_, err = storage.BuildFullKey("my-group", mergeStorageNamespace, sk1)
		require.NoError(t, err)
		_, err = storage.BuildFullKey("my-group", mergeStorageNamespace, lk1)
		require.NoError(t, err)

		// resolvePodID bounds and sanitizes POD_NAME and guarantees distinct IDs per instance.
		t.Setenv("POD_NAME", strings.Repeat("a", 120)+" bad\tname")
		id1 := resolvePodID("")
		id2 := resolvePodID("")
		assert.NotEqual(t, id1, id2)
		assert.LessOrEqual(t, len(id1), maxPodIDPrefixRunes+9)
		assert.NotContains(t, id1, " ")

		assert.Equal(t, int64(0), mem.SnapshotMetrics().ActiveWatchers)
	})
}
