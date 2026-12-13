package bulk

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"cloud.google.com/go/bigquery"
	_bq "github.com/Trendyol/go-dcp-bq/bigquery"
	"github.com/Trendyol/go-dcp-bq/bigquery/v1/client"
	"github.com/Trendyol/go-dcp-bq/config"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/storage"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

const (
	tracerName                    = "github.com/Trendyol/go-dcp-bq"
	defaultCleanupTimeout         = 10 * time.Second
	maxByteEstimateRecursionDepth = 8
)

var tracer = otel.Tracer(tracerName)

// Options configures optional overrides when constructing a BigQuery Bulk processor.
type Options struct {
	Client              client.Client
	SinkResponseHandler SinkResponseHandler
	Storage             storage.Storage
	PodID               string
}

type stagedAck struct {
	ackFn    func()
	commitFn func()
}

type appendRowSaver struct {
	row          _bq.Row
	hasEventTime bool
	hasOpType    bool
}

func (s *appendRowSaver) Save() (map[string]bigquery.Value, string, error) {
	values := make(map[string]bigquery.Value, len(s.row.Data)+2)
	for k, v := range s.row.Data {
		values[k] = v
	}
	if _, hasKey := values[config.CBKey]; !hasKey && s.row.Key != "" {
		values[config.CBKey] = s.row.Key
	}
	if s.hasOpType {
		values[config.OperationType] = string(s.row.OperationType)
	}
	if s.hasEventTime {
		values[config.EventTime] = s.row.EventTime
	}
	return values, s.row.InsertID, nil
}

type stagingRowSaver struct {
	row _bq.Row
	seq int64
}

func (s *stagingRowSaver) Save() (map[string]bigquery.Value, string, error) {
	values, insertID, err := s.row.Save()
	if err != nil {
		return nil, "", err
	}
	values[config.CBSeq] = s.seq
	return values, insertID, nil
}

// Bulk manages BigQuery streaming inserts, staging-table MERGE orchestration, retries, and DCP acking.
type Bulk struct {
	bigQueryClient      client.Client
	ownsClient          bool
	dcpCheckpointCommit func()
	sinkResponseHandler SinkResponseHandler
	config              config.BulkConfiguration
	targetTable         _bq.Identifier
	targetColumns       []string
	targetHasEventTime  bool
	targetHasOpType     bool
	writeMode           string
	disableInsertID     bool
	requestTimeout      time.Duration
	queryTimeout        time.Duration
	maxRetries          int
	minRetryDelay       time.Duration
	maxRetryDelay       time.Duration
	manualCheckpoint    bool

	// Staging state for merge mode (all guarded by stagingMu).
	// Lock order across Bulk: mergeMu -> distributed lease -> stagingMu.
	mergeMu             sync.Mutex
	stagingMu           sync.Mutex
	stagingTable        *_bq.Identifier
	stagedKeys          map[string]struct{}
	stagedCount         int
	stagingSeq          int64
	stagedHasDuplicates bool
	directMergeFallback bool
	stagedAcks          []stagedAck
	mergeFatalMu        sync.Mutex
	mergeFatal          any

	// Pipeline state for append mode when concurrentRequest > 1.
	pipeline *bulkPipeline

	// Multi-pod MERGE coordinator backed by go-dcp internal storage (merge mode only).
	coordinator *mergeCoordinator

	// Background merge ticker lifecycle (guarded by lifecycleMu against Close).
	lifecycleMu sync.Mutex
	bgStarted   bool
	bgClosing   bool
	stopCh      chan struct{}
	bgWg        sync.WaitGroup

	reqCtx     context.Context
	reqCancel  context.CancelFunc
	loopCtx    context.Context
	loopCancel context.CancelFunc
	commitMu   sync.Mutex
	closeOnce  sync.Once

	metrics       *bulkMetrics
	pendingCommit atomic.Bool
	rebalancing   atomic.Bool
	shuttingDown  atomic.Bool
	explicitClose atomic.Bool
	closed        atomic.Bool
	canceled      atomic.Bool
}

// New creates a BigQuery Bulk processor using configuration defaults and a managed BigQuery client.
func New(cfg *config.Connector, dcpCheckpointCommit func()) (*Bulk, error) {
	return NewWithOptions(cfg, dcpCheckpointCommit, Options{})
}

// NewWithOptions creates a BigQuery Bulk processor with optional custom Client or SinkResponseHandler.
func NewWithOptions(cfg *config.Connector, dcpCheckpointCommit func(), opts Options) (*Bulk, error) {
	if cfg == nil {
		return nil, errors.New("config cannot be nil")
	}

	cp := cfg.Clone()
	cp.ApplyDefaults()

	if opts.Client == nil {
		if err := cp.Validate(); err != nil {
			return nil, err
		}
	} else if err := cp.BigQuery.ValidateRuntime(); err != nil {
		return nil, err
	}

	writeMode, err := config.NormalizeWriteMode(cp.BigQuery.WriteMode)
	if err != nil {
		return nil, err
	}

	bqClient := opts.Client
	ownsClient := false
	if bqClient == nil {
		initCtx, initCancel := context.WithTimeout(context.Background(), cp.BigQuery.RequestTimeout)
		bqClient, err = client.NewBigQueryClient(initCtx, cp.BigQuery)
		initCancel()
		if err != nil {
			return nil, err
		}
		ownsClient = true
	}

	metaCtx, metaCancel := context.WithTimeout(context.Background(), cp.BigQuery.RequestTimeout)
	columns, hasEventTime, hasOpType, err := validateAndLoadTargetColumns(metaCtx, bqClient, cp.BigQuery, writeMode)
	metaCancel()
	if err != nil {
		if ownsClient {
			_ = bqClient.Close()
		}
		return nil, err
	}

	reqCtx, reqCancel := context.WithCancel(context.Background())
	loopCtx, loopCancel := context.WithCancel(reqCtx)

	b := &Bulk{
		bigQueryClient:      bqClient,
		ownsClient:          ownsClient,
		dcpCheckpointCommit: dcpCheckpointCommit,
		sinkResponseHandler: opts.SinkResponseHandler,
		config:              cp.BigQuery.Bulk,
		targetTable:         *_bq.NewIdentifier(cp.BigQuery.ProjectId, cp.BigQuery.DatasetId, cp.BigQuery.TableId),
		targetColumns:       columns,
		targetHasEventTime:  hasEventTime,
		targetHasOpType:     hasOpType,
		writeMode:           writeMode,
		disableInsertID:     cp.BigQuery.DisableInsertID,
		requestTimeout:      cp.BigQuery.RequestTimeout,
		queryTimeout:        cp.BigQuery.QueryTimeout,
		maxRetries:          cp.BigQuery.RetryPolicy.EffectiveMaxRetries(),
		minRetryDelay:       cp.BigQuery.RetryPolicy.MinRetryDelay,
		maxRetryDelay:       cp.BigQuery.RetryPolicy.MaxRetryDelay,
		manualCheckpoint:    strings.EqualFold(strings.TrimSpace(cp.Dcp.Checkpoint.Type), "manual"),
		directMergeFallback: cp.BigQuery.WithoutAuthentication && strings.TrimSpace(cp.BigQuery.Endpoint) != "",
		stagedKeys:          make(map[string]struct{}, min(max(cp.BigQuery.Bulk.MaxBufferSize, 64), 16384)),
		stopCh:              make(chan struct{}),
		reqCtx:              reqCtx,
		reqCancel:           reqCancel,
		loopCtx:             loopCtx,
		loopCancel:          loopCancel,
		metrics:             newBulkMetrics(),
	}

	if writeMode == config.WriteModeAppend && cp.BigQuery.Bulk.ConcurrentRequest > 1 {
		b.pipeline = newBulkPipeline(cp.BigQuery.Bulk.ConcurrentRequest, cp.BigQuery.Bulk.MaxBufferSize)
	}
	if writeMode == config.WriteModeMerge && opts.Storage != nil && !cp.Dcp.Storage.Disabled {
		coord, coordErr := newMergeCoordinator(opts.Storage, b.targetTable, cp.BigQuery.Bulk.MergeCoordination, opts.PodID)
		if coordErr != nil {
			if ownsClient {
				_ = bqClient.Close()
			}
			loopCancel()
			reqCancel()
			return nil, coordErr
		}
		b.coordinator = coord
	}

	if initHandler, ok := opts.SinkResponseHandler.(SinkResponseHandlerInit); ok {
		initHandler.OnInit(&SinkResponseHandlerInitContext{Config: cp})
	}

	return b, nil
}

func validateAndLoadTargetColumns(
	ctx context.Context,
	bqClient client.Client,
	bqCfg config.BigQuery,
	writeMode string,
) ([]string, bool, bool, error) {
	columns, err := bqClient.GetTableColumns(ctx, bqCfg.ProjectId, bqCfg.DatasetId, bqCfg.TableId)
	if err != nil {
		return nil, false, false, fmt.Errorf("target table does not exist or is not accessible: %w", err)
	}

	hasCBKey := false
	hasEventTime := false
	hasOpType := false
	filtered := make([]string, 0, len(columns))
	for _, col := range columns {
		switch col {
		case config.CBKey:
			hasCBKey = true
		case config.EventTime:
			hasEventTime = true
		case config.OperationType:
			hasOpType = true
		default:
			filtered = append(filtered, col)
		}
	}

	if writeMode == config.WriteModeMerge && !hasCBKey {
		return nil, false, false, fmt.Errorf("target table must contain %q column for DCP merge operations", config.CBKey)
	}

	return filtered, hasEventTime, hasOpType, nil
}

// GetClient returns the underlying BigQuery Client.
func (b *Bulk) GetClient() client.Client {
	if b == nil {
		return nil
	}
	return b.bigQueryClient
}

// LastMergeState returns the latest cluster-wide MergeState observed from go-dcp storage.
func (b *Bulk) LastMergeState() (MergeState, bool) {
	if b == nil || b.coordinator == nil {
		return MergeState{}, false
	}
	return b.coordinator.LastState()
}

// GetMetric returns the legacy latency metrics snapshot in a race-free way.
func (b *Bulk) GetMetric() *_bq.Metric {
	if b == nil || b.metrics == nil {
		return &_bq.Metric{}
	}
	return &_bq.Metric{
		ProcessLatencyMs:            b.metrics.processLatencyMs.Load(),
		BulkRequestProcessLatencyMs: b.metrics.bulkRequestProcessLatencyMs.Load(),
	}
}

// SnapshotMetrics returns an immutable snapshot of all 23 BigQuery connector metrics.
func (b *Bulk) SnapshotMetrics() _bq.MetricsSnapshot {
	if b == nil || b.metrics == nil {
		return _bq.MetricsSnapshot{
			BatchDuration:  emptyHistogramSnapshot(DurationHistogramBuckets),
			BatchSize:      emptyHistogramSnapshot(BatchSizeHistogramBuckets),
			BatchBytes:     emptyHistogramSnapshot(BatchBytesHistogramBuckets),
			InsertDuration: emptyHistogramSnapshot(DurationHistogramBuckets),
			MergeDuration:  emptyHistogramSnapshot(DurationHistogramBuckets),
			MapperDuration: emptyHistogramSnapshot(DurationHistogramBuckets),
			ErrorsByClass: map[string]uint64{
				errClassRateLimit:   0,
				errClassTimeout:     0,
				errClassUnavailable: 0,
				errClassConflict:    0,
				errClassInvalid:     0,
				errClassAuth:        0,
				errClassOther:       0,
			},
		}
	}

	var inFlightBatches, pendingAcks int64
	var slotWaits, keyConflictWaits uint64
	if b.pipeline != nil {
		inFlightBatches = int64(b.pipeline.inFlightCount())
		pendingAcks = int64(b.pipeline.pendingCount())
		slotWaits = b.pipeline.slotWaitTotal.Load()
		keyConflictWaits = b.pipeline.keyConflictWaitTotal.Load()
	} else if b.writeMode == config.WriteModeMerge {
		pendingAcks = b.metrics.pendingAcksCurrent.Load()
	}

	return _bq.MetricsSnapshot{
		ProcessLatencyMs:            b.metrics.processLatencyMs.Load(),
		BulkRequestProcessLatencyMs: b.metrics.bulkRequestProcessLatencyMs.Load(),
		BulkRequestSize:             b.metrics.bulkRequestSize.Load(),
		BulkRequestByteSize:         b.metrics.bulkRequestByteSize.Load(),
		BatchFlushesSuccess:         b.metrics.batchFlushesSuccess.Load(),
		BatchFlushesError:           b.metrics.batchFlushesError.Load(),
		BatchDuration:               b.metrics.batchDuration.snapshot(),
		BatchSize:                   b.metrics.batchSize.snapshot(),
		BatchBytes:                  b.metrics.batchBytes.snapshot(),
		InsertDuration:              b.metrics.insertDuration.snapshot(),
		MergeDuration:               b.metrics.mergeDuration.snapshot(),
		MapperDuration:              b.metrics.mapperDuration.snapshot(),
		RowsInsertedSuccess:         b.metrics.rowsInsertedSuccess.Load(),
		RowsInsertedError:           b.metrics.rowsInsertedError.Load(),
		MergeQueriesSuccess:         b.metrics.mergeQueriesSuccess.Load(),
		MergeQueriesError:           b.metrics.mergeQueriesError.Load(),
		RetriedOperationsTotal:      b.metrics.retriedOperationsTotal.Load(),
		ErrorsByClass: map[string]uint64{
			errClassRateLimit:   b.metrics.errRateLimit.Load(),
			errClassTimeout:     b.metrics.errTimeout.Load(),
			errClassUnavailable: b.metrics.errUnavailable.Load(),
			errClassConflict:    b.metrics.errConflict.Load(),
			errClassInvalid:     b.metrics.errInvalid.Load(),
			errClassAuth:        b.metrics.errAuth.Load(),
			errClassOther:       b.metrics.errOther.Load(),
		},
		SkippedEventsTotal:     b.metrics.skippedEventsTotal.Load(),
		StagedRowsCurrent:      b.metrics.stagedRowsCurrent.Load(),
		InFlightBatches:        inFlightBatches,
		InFlightRequests:       b.metrics.inFlightRequests.Load(),
		PendingAcks:            pendingAcks,
		SlotWaitsTotal:         slotWaits,
		KeyConflictWaitsTotal:  keyConflictWaits,
		SinkHandlerErrorsTotal: b.metrics.sinkHandlerErrorsTotal.Load(),
	}
}

// StartBulk starts the periodic MERGE loop (and merge state watcher when coordinated) in merge mode.
func (b *Bulk) StartBulk() {
	if b == nil || b.writeMode != config.WriteModeMerge || b.config.QueryExecuteTickerDuration <= 0 {
		return
	}
	b.lifecycleMu.Lock()
	if b.bgStarted || b.bgClosing || b.IsClosed() {
		b.lifecycleMu.Unlock()
		return
	}
	b.bgStarted = true
	b.bgWg.Add(1)
	b.lifecycleMu.Unlock()

	if b.coordinator != nil {
		b.coordinator.Start(b.loopCtx)
	}
	go b.runQueryExecuteLoop()
}

func (b *Bulk) runQueryExecuteLoop() {
	defer b.bgWg.Done()

	// Jitter every scheduled MERGE interval (+/-20% via crypto/rand) so pods started together
	// in a multi-pod deployment do not fire MERGE queries in lockstep against the target table.
	timer := time.NewTimer(b.nextScheduledMergeDelay())
	defer timer.Stop()

	for {
		select {
		case <-b.stopCh:
			return
		case <-b.loopCtx.Done():
			return
		case <-timer.C:
			nextDelay := b.runScheduledMergeTick()
			timer.Reset(nextDelay)
		}
	}
}

func (b *Bulk) nextScheduledMergeDelay() time.Duration {
	if b.coordinator != nil {
		return b.coordinator.nextScheduledDelay(b.config.QueryExecuteTickerDuration)
	}
	return jitteredBackoff(b.config.QueryExecuteTickerDuration)
}

func (b *Bulk) isScheduledLoopInactive() bool {
	return b.IsClosed() || b.canceled.Load() || b.loopCtx.Err() != nil
}

func (b *Bulk) acquireScheduledLease() (lease *activeMergeLease, proceed bool, deferDelay time.Duration) {
	if b.coordinator == nil {
		return nil, true, 0
	}
	b.coordinator.refreshStateIfWatchInactive(b.loopCtx)
	if rem, lastWasSelf := b.coordinator.cooldownRemaining(); rem > 0 {
		return nil, false, b.coordinator.nextCooldownDelay(rem, lastWasSelf)
	}
	lease, acquired, fallback, delay := b.coordinator.tryAcquireForScheduled(b.loopCtx)
	if !acquired && !fallback {
		if delay <= 0 {
			delay = b.coordinator.nextLockContentionDelay()
		}
		return nil, false, delay
	}
	if lease != nil && lease.IsLost() {
		lease.Finish(false, 0, 0)
		return nil, false, b.coordinator.nextLockContentionDelay()
	}
	return lease, true, 0
}

func (b *Bulk) runScheduledMergeTick() time.Duration {
	if b.isScheduledLoopInactive() || b.metrics.stagedRowsCurrent.Load() == 0 {
		return b.nextScheduledMergeDelay()
	}
	if !b.mergeMu.TryLock() {
		return b.nextScheduledMergeDelay()
	}
	defer b.mergeMu.Unlock()

	if b.isScheduledLoopInactive() || b.metrics.stagedRowsCurrent.Load() == 0 {
		return b.nextScheduledMergeDelay()
	}

	lease, proceed, deferDelay := b.acquireScheduledLease()
	if !proceed {
		return deferDelay
	}
	if b.isScheduledLoopInactive() {
		lease.Finish(false, 0, 0)
		return b.nextScheduledMergeDelay()
	}

	if err := b.executeMergeWithLease(lease); err != nil && !errors.Is(err, context.Canceled) {
		logger.Log.Error("error while executing scheduled merge query",
			"error", config.SanitizeCredentialsInText(err.Error()))
		b.recordMergeFatal(err)
	}

	return b.nextScheduledMergeDelay()
}

func (b *Bulk) recordMergeFatal(err any) {
	b.mergeFatalMu.Lock()
	if b.mergeFatal == nil {
		b.mergeFatal = err
	}
	b.mergeFatalMu.Unlock()
}

func (b *Bulk) hasMergeFatal() bool {
	b.mergeFatalMu.Lock()
	has := b.mergeFatal != nil
	b.mergeFatalMu.Unlock()
	return has
}

func (b *Bulk) takeMergeFatal() any {
	b.mergeFatalMu.Lock()
	err := b.mergeFatal
	b.mergeFatal = nil
	b.mergeFatalMu.Unlock()
	return err
}

// IsClosed reports whether Close has been called.
func (b *Bulk) IsClosed() bool {
	return b == nil || b.closed.Load()
}

// IsStopping reports whether shutdown, explicit close, or cancellation is in progress.
func (b *Bulk) IsStopping() bool {
	return b == nil || b.shuttingDown.Load() || b.explicitClose.Load() || b.canceled.Load()
}

// MarkShuttingDown marks the bulk processor as entering graceful shutdown.
func (b *Bulk) MarkShuttingDown() {
	if b != nil {
		b.shuttingDown.Store(true)
	}
}

// MarkExplicitClose marks that Connector.Close() was called explicitly.
func (b *Bulk) MarkExplicitClose() {
	if b != nil {
		b.explicitClose.Store(true)
	}
}

// Cancel immediately cancels in-flight BigQuery RPCs and wakes blocked pipeline waiters.
func (b *Bulk) Cancel() {
	if b == nil {
		return
	}
	b.canceled.Store(true)
	if b.reqCancel != nil {
		b.reqCancel()
	}
	if b.pipeline != nil {
		b.pipeline.cancel()
	}
}

// PrepareStartRebalancing pauses new batch intake during rebalance transitions.
func (b *Bulk) PrepareStartRebalancing() {
	if b != nil {
		b.rebalancing.Store(true)
	}
}

// PrepareEndRebalancing resumes batch intake before DCP streams open.
func (b *Bulk) PrepareEndRebalancing() {
	if b != nil {
		b.rebalancing.Store(false)
	}
}

// RecordMapperDuration observes micro-batch mapper execution duration.
func (b *Bulk) RecordMapperDuration(dur time.Duration) {
	if b != nil && b.metrics != nil {
		b.metrics.mapperDuration.observe(dur.Seconds())
	}
}

// RecordSkippedEvents increments the counter of DCP events mapped to zero rows.
func (b *Bulk) RecordSkippedEvents(n uint64) {
	if b != nil && b.metrics != nil && n > 0 {
		b.metrics.skippedEventsTotal.Add(n)
	}
}

// FlushPendingCommit executes any pending manual checkpoint commit synchronously.
func (b *Bulk) FlushPendingCommit() {
	if b == nil || !b.manualCheckpoint || b.dcpCheckpointCommit == nil {
		return
	}
	if !b.pendingCommit.Swap(false) {
		return
	}
	b.commitMu.Lock()
	b.dcpCheckpointCommit()
	b.commitMu.Unlock()
}

func (b *Bulk) onBatchAcked(commitFn func()) {
	if !b.manualCheckpoint {
		return
	}
	b.pendingCommit.Store(true)
	if commitFn != nil {
		b.commitMu.Lock()
		if b.pendingCommit.Swap(false) {
			commitFn()
		}
		b.commitMu.Unlock()
		return
	}
	b.FlushPendingCommit()
}

// Drain flushes all in-flight appends (append mode) or merges all staged rows (merge mode) synchronously.
func (b *Bulk) Drain() {
	if b == nil {
		return
	}
	if b.pipeline != nil {
		b.pipeline.drain(b, true)
		return
	}
	if b.writeMode == config.WriteModeMerge {
		if err := b.drainMerge(); err != nil && !errors.Is(err, context.Canceled) {
			b.handleFatalOrStop(err)
		}
	}
}

func (b *Bulk) drainMerge() error {
	b.mergeMu.Lock()
	defer b.mergeMu.Unlock()

	if fatal := b.takeMergeFatal(); fatal != nil {
		if e, ok := fatal.(error); ok {
			return e
		}
		return fmt.Errorf("%v", fatal)
	}
	if b.canceled.Load() || b.reqCtx.Err() != nil {
		return b.reqCtx.Err()
	}
	return b.executeMandatoryMergeUnderMergeMu()
}

// TakeFatalErr drains and returns any deferred fatal error recorded during shutdown.
func (b *Bulk) TakeFatalErr() any {
	if b == nil {
		return nil
	}
	if b.pipeline != nil {
		return b.pipeline.drainErr()
	}
	return b.takeMergeFatal()
}

// Close cleanly stops background tickers, flushes/merges pending rows without deadlock,
// removes any unused staging table, flushes manual checkpoints, and closes the BigQuery client.
func (b *Bulk) Close() error {
	if b == nil {
		return nil
	}
	var closeErr error
	b.closeOnce.Do(func() {
		b.lifecycleMu.Lock()
		b.bgClosing = true
		b.lifecycleMu.Unlock()

		if b.loopCancel != nil {
			b.loopCancel()
		}
		close(b.stopCh)
		b.bgWg.Wait()

		b.closed.Store(true)

		if b.pipeline != nil {
			b.pipeline.wake()
			b.pipeline.drain(b, false)
		}

		if b.writeMode == config.WriteModeMerge {
			b.mergeMu.Lock()
			if !b.canceled.Load() && b.reqCtx.Err() == nil && !b.hasMergeFatal() {
				if err := b.executeMandatoryMergeUnderMergeMu(); err != nil && !errors.Is(err, context.Canceled) {
					logger.Log.Error("error while executing final merge on close",
						"error", config.SanitizeCredentialsInText(err.Error()))
					b.recordMergeFatal(err)
					closeErr = err
				}
			}
			var leftover *_bq.Identifier
			b.stagingMu.Lock()
			if b.stagingTable != nil {
				id := *b.stagingTable
				leftover = &id
				b.stagingTable = nil
			}
			b.stagingMu.Unlock()
			b.mergeMu.Unlock()

			if leftover != nil {
				b.cleanupStagingTable(*leftover)
			}
		}

		if b.coordinator != nil {
			b.coordinator.Stop()
		}

		b.FlushPendingCommit()
		if b.reqCancel != nil {
			b.reqCancel()
		}

		if closer, ok := b.sinkResponseHandler.(SinkResponseHandlerCloser); ok {
			closer.Close()
		}

		if b.ownsClient && b.bigQueryClient != nil {
			if err := b.bigQueryClient.Close(); err != nil {
				logger.Log.Error("failed to close bigquery client",
					"error", config.SanitizeCredentialsInText(err.Error()))
				if closeErr == nil {
					closeErr = err
				}
			}
		}
	})
	return closeErr
}

// AddActions implements the legacy bigquery.Bulk interface for single-event callers.
func (b *Bulk) AddActions(ctx *models.ListenerContext, eventTime time.Time, actions []_bq.Row) error {
	if b == nil || b.IsClosed() {
		return errors.New("bulk writer is closed")
	}
	if b.rebalancing.Load() {
		logger.Log.Warn("could not add new items to batch while rebalancing")
		return errors.New("writer is rebalancing")
	}
	ackFn := func() {
		if ctx != nil {
			ctx.Ack()
		}
	}
	b.ProcessBatch(
		1,
		func(_ int) (time.Time, []_bq.Row) {
			return eventTime, actions
		},
		ackFn,
		nil,
	)
	return nil
}

// ProcessBatch processes one go-dcp micro-batch in merge mode or append mode.
func (b *Bulk) ProcessBatch(
	count int,
	getItem func(i int) (eventTime time.Time, rows []_bq.Row),
	ackFn func(),
	commitFn func(),
) {
	if b == nil || count <= 0 || b.IsClosed() || b.rebalancing.Load() {
		return
	}
	if b.writeMode == config.WriteModeAppend {
		if b.pipeline != nil {
			b.processBatchAppendAsync(count, getItem, ackFn, commitFn)
		} else {
			b.processBatchAppendSync(count, getItem, ackFn, commitFn)
		}
		return
	}
	b.processBatchMerge(count, getItem, ackFn, commitFn)
}

func (b *Bulk) isUnavailable() bool {
	return b.IsClosed() || b.canceled.Load() || b.reqCtx.Err() != nil
}

func (b *Bulk) collectBatchRows(
	count int,
	getItem func(i int) (eventTime time.Time, rows []_bq.Row),
) ([]_bq.Row, int64, time.Time) {
	rows := make([]_bq.Row, 0, count)
	var byteSize int64
	var latestEventTime time.Time
	for i := range count {
		evTime, itemRows := getItem(i)
		if evTime.After(latestEventTime) {
			latestEventTime = evTime
		}
		for _, r := range itemRows {
			if b.disableInsertID {
				r.InsertID = ""
			}
			rows = append(rows, r)
			byteSize += estimateRowSize(&r)
		}
	}
	return rows, byteSize, latestEventTime
}

func (b *Bulk) handleMergeError(err error) {
	if errors.Is(err, context.Canceled) || b.canceled.Load() || b.reqCtx.Err() != nil {
		return
	}
	b.handleFatalOrStop(err)
}

func (b *Bulk) handleEmptyMergeBatchLocked(ackFn, commitFn func()) {
	if len(b.stagedAcks) == 0 && b.stagedCount == 0 {
		if ackFn != nil {
			ackFn()
		}
		b.onBatchAcked(commitFn)
		return
	}
	b.stagedAcks = append(b.stagedAcks, stagedAck{ackFn: ackFn, commitFn: commitFn})
	b.metrics.pendingAcksCurrent.Store(int64(len(b.stagedAcks)))
}

func (b *Bulk) stageRowsLocked(coalesced []_bq.Row, byteSize int64) error {
	stagingID, err := b.ensureStagingTableLocked()
	if err != nil {
		return err
	}

	ctx, span := tracer.Start(b.reqCtx, "bigquery.flush", trace.WithAttributes(
		attribute.String("bigquery.write_mode", b.writeMode),
		attribute.Int("bigquery.batch.rows", len(coalesced)),
		attribute.Int64("bigquery.batch.bytes", byteSize),
	))
	defer span.End()

	// Reserve a strictly monotonic __cb_seq range in DCP arrival order before parallel chunk inserts
	// so ROW_NUMBER() OVER (PARTITION BY __cb_key ORDER BY __cb_seq DESC) resolves duplicates deterministically
	// even when multiple updates share the same second-precision timestamp or span multiple batches.
	baseSeq := b.stagingSeq
	b.stagingSeq += int64(len(coalesced))

	stagingTable := b.bigQueryClient.GetTable(stagingID.ProjectId, stagingID.DatasetId, stagingID.TableName)
	if err := b.insertRowsInParallel(ctx, stagingTable, stagingID.ToTableId(), coalesced, false, baseSeq); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, config.SanitizeCredentialsInText(err.Error()))
		return err
	}

	for i := range coalesced {
		if k := coalesced[i].EffectiveKey(); k != "" {
			if _, exists := b.stagedKeys[k]; exists {
				b.stagedHasDuplicates = true
			}
			b.stagedKeys[k] = struct{}{}
		}
	}
	b.stagedCount += len(coalesced)
	b.metrics.stagedRowsCurrent.Store(int64(b.stagedCount))
	return nil
}

func (b *Bulk) processBatchMerge(
	count int,
	getItem func(i int) (eventTime time.Time, rows []_bq.Row),
	ackFn func(),
	commitFn func(),
) {
	if b.isUnavailable() {
		return
	}
	if fatal := b.takeMergeFatal(); fatal != nil {
		if !b.IsStopping() && !b.IsClosed() {
			panic(fatal)
		}
		return
	}

	rows, byteSize, latestEventTime := b.collectBatchRows(count, getItem)
	if b.isUnavailable() {
		return
	}

	b.stagingMu.Lock()
	if b.isUnavailable() {
		b.stagingMu.Unlock()
		return
	}

	if len(rows) == 0 {
		b.handleEmptyMergeBatchLocked(ackFn, commitFn)
		b.stagingMu.Unlock()
		return
	}

	started := time.Now()
	coalesced := b.coalesceRows(rows)
	if err := b.stageRowsLocked(coalesced, byteSize); err != nil {
		b.stagingMu.Unlock()
		b.recordFlushMetrics(started, latestEventTime, len(rows), byteSize, false)
		b.handleMergeError(err)
		return
	}

	b.stagedAcks = append(b.stagedAcks, stagedAck{ackFn: ackFn, commitFn: commitFn})
	b.metrics.pendingAcksCurrent.Store(int64(len(b.stagedAcks)))
	b.recordFlushMetrics(started, latestEventTime, len(rows), byteSize, true)

	needMerge := b.config.QueryExecuteThresholdCount > 0 && b.stagedCount >= b.config.QueryExecuteThresholdCount
	b.stagingMu.Unlock()

	if needMerge {
		if err := b.executeMandatoryMerge(); err != nil {
			b.handleMergeError(err)
		}
	}
}

func (b *Bulk) processBatchAppendSync(
	count int,
	getItem func(i int) (eventTime time.Time, rows []_bq.Row),
	ackFn func(),
	commitFn func(),
) {
	if b.IsClosed() || b.canceled.Load() || b.reqCtx.Err() != nil {
		return
	}

	rows := make([]_bq.Row, 0, count)
	var byteSize int64
	var latestEventTime time.Time
	for i := range count {
		evTime, itemRows := getItem(i)
		if evTime.After(latestEventTime) {
			latestEventTime = evTime
		}
		for _, r := range itemRows {
			if b.disableInsertID {
				r.InsertID = ""
			}
			rows = append(rows, r)
			byteSize += estimateRowSize(&r)
		}
	}

	if b.IsClosed() || b.canceled.Load() || b.reqCtx.Err() != nil {
		return
	}
	if len(rows) == 0 {
		if ackFn != nil {
			ackFn()
		}
		b.onBatchAcked(commitFn)
		return
	}

	err := b.executeAppendBatch(rows, byteSize, latestEventTime)
	if err != nil {
		if errors.Is(err, context.Canceled) || b.canceled.Load() || b.reqCtx.Err() != nil {
			return
		}
		b.handleFatalOrStop(err)
		return
	}

	if ackFn != nil {
		ackFn()
	}
	b.onBatchAcked(commitFn)
}

func (b *Bulk) processBatchAppendAsync(
	count int,
	getItem func(i int) (eventTime time.Time, rows []_bq.Row),
	ackFn func(),
	commitFn func(),
) {
	if !b.pipeline.beginMapping(b) {
		return
	}
	mappingReleased := false
	defer func() {
		if !mappingReleased {
			b.pipeline.endMapping()
		}
	}()

	slot, ok := b.pipeline.acquireSlot(b, count)
	if !ok {
		return
	}

	for i := range count {
		evTime, itemRows := getItem(i)
		for _, r := range itemRows {
			if b.disableInsertID {
				r.InsertID = ""
			}
			slot.add(r, estimateRowSize(&r), evTime)
		}
	}

	if len(slot.rows) == 0 {
		b.pipeline.recycleSlot(slot, b.config.MaxBufferSize)
		mappingReleased = true
		b.pipeline.endMapping()
		b.pipeline.submitEmpty(b, ackFn, commitFn)
		return
	}

	mappingReleased = true
	b.pipeline.submit(b, slot, ackFn, commitFn, true)
}

func (b *Bulk) executeAppendBatchSafe(rows []_bq.Row, byteSize int64, latestEventTime time.Time) (panicVal any, canceled bool) {
	defer func() {
		if r := recover(); r != nil {
			panicVal = r
		}
	}()
	err := b.executeAppendBatch(rows, byteSize, latestEventTime)
	if err != nil {
		if errors.Is(err, context.Canceled) || b.canceled.Load() || b.reqCtx.Err() != nil {
			return nil, true
		}
		return err, false
	}
	return nil, false
}

func (b *Bulk) executeAppendBatch(rows []_bq.Row, byteSize int64, latestEventTime time.Time) error {
	if err := b.reqCtx.Err(); err != nil {
		return err
	}

	ctx, span := tracer.Start(b.reqCtx, "bigquery.flush", trace.WithAttributes(
		attribute.String("bigquery.write_mode", b.writeMode),
		attribute.Int("bigquery.batch.rows", len(rows)),
		attribute.Int64("bigquery.batch.bytes", byteSize),
	))
	defer span.End()

	started := time.Now()
	target := b.bigQueryClient.GetTable(b.targetTable.ProjectId, b.targetTable.DatasetId, b.targetTable.TableName)
	err := b.insertRowsInParallel(ctx, target, b.targetTable.ToTableId(), rows, true, 0)
	b.recordFlushMetrics(started, latestEventTime, len(rows), byteSize, err == nil)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, config.SanitizeCredentialsInText(err.Error()))
		return err
	}
	return nil
}

func (b *Bulk) handleFatalOrStop(err error) {
	if b.IsStopping() || b.IsClosed() {
		return
	}
	panic(err)
}

func (b *Bulk) coalesceRows(rows []_bq.Row) []_bq.Row {
	if len(rows) <= 1 || b.sinkResponseHandler != nil {
		return rows
	}

	lastIdx := make(map[string]int, len(rows))
	hasDup := false
	for i := range rows {
		k := rows[i].EffectiveKey()
		if k == "" {
			continue
		}
		if _, exists := lastIdx[k]; exists {
			hasDup = true
		}
		lastIdx[k] = i
	}
	if !hasDup {
		return rows
	}

	out := make([]_bq.Row, 0, len(rows))
	for i := range rows {
		k := rows[i].EffectiveKey()
		if k != "" && lastIdx[k] != i {
			continue
		}
		out = append(out, rows[i])
	}
	return out
}

func (b *Bulk) ensureStagingTableLocked() (*_bq.Identifier, error) {
	if b.stagingTable != nil {
		return b.stagingTable, nil
	}
	id, err := b.bigQueryClient.CreateTemporaryTable(
		b.targetTable.ProjectId,
		b.targetTable.DatasetId,
		b.targetTable.TableName,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create temporary staging table: %w", err)
	}
	b.stagingTable = id
	return id, nil
}

func (b *Bulk) executeDirectMergeFallbackLocked(stagingTableName string) error {
	if b.stagedHasDuplicates {
		dedupSQL, err := _bq.BuildStagingDedupQuery(stagingTableName)
		if err != nil {
			return err
		}
		if err := b.runMergeWithRetry(dedupSQL, stagingTableName); err != nil {
			return err
		}
	}
	directSQL, err := _bq.BuildDirectMergeQuery(
		b.targetTable.ProjectId,
		b.targetTable.DatasetId,
		b.targetTable.TableName,
		stagingTableName,
		b.targetColumns,
	)
	if err != nil {
		return err
	}
	return b.runMergeWithRetry(directSQL, stagingTableName)
}

func (b *Bulk) executeMandatoryMerge() error {
	b.mergeMu.Lock()
	defer b.mergeMu.Unlock()
	return b.executeMandatoryMergeUnderMergeMu()
}

func (b *Bulk) executeMandatoryMergeUnderMergeMu() error {
	if err := b.reqCtx.Err(); err != nil {
		return err
	}
	b.stagingMu.Lock()
	hasStaged := b.stagedCount > 0 && b.stagingTable != nil
	if !hasStaged && len(b.stagedAcks) > 0 {
		b.ackStagedLocked()
	}
	b.stagingMu.Unlock()
	if !hasStaged {
		return nil
	}

	var lease *activeMergeLease
	if b.coordinator != nil {
		var proceed bool
		lease, proceed = b.coordinator.acquireForMandatory(b.reqCtx)
		if !proceed {
			return b.reqCtx.Err()
		}
	}
	return b.executeMergeWithLease(lease)
}

func (b *Bulk) runMergeQueryLocked(stagingTableName string) error {
	if b.directMergeFallback {
		return b.executeDirectMergeFallbackLocked(stagingTableName)
	}
	sql, err := _bq.BuildMergeQuery(
		b.targetTable.ProjectId,
		b.targetTable.DatasetId,
		b.targetTable.TableName,
		stagingTableName,
		b.targetColumns,
	)
	if err != nil {
		return err
	}
	mergeErr := b.runMergeWithRetry(sql, stagingTableName)
	if isSingleTableMergeSourceError(mergeErr) {
		logger.Log.Info("bigquery endpoint requires single-table MERGE source; switching to staging deduplication + direct MERGE",
			"target", b.targetTable.ToTableId())
		b.directMergeFallback = true
		return b.executeDirectMergeFallbackLocked(stagingTableName)
	}
	return mergeErr
}

// executeMergeWithLease executes the BigQuery MERGE under the universal lock order
// (mergeMu -> distributed lease -> stagingMu). It releases stagingMu immediately after
// clearing staging state and acking DCP batches, then finishes the lease and deletes
// the private staging table outside stagingMu.
func (b *Bulk) executeMergeWithLease(lease *activeMergeLease) error {
	defer lease.Finish(false, 0, 0)

	if err := b.reqCtx.Err(); err != nil {
		return err
	}

	b.stagingMu.Lock()
	if b.stagedCount == 0 || b.stagingTable == nil {
		if len(b.stagedAcks) > 0 {
			b.ackStagedLocked()
		}
		b.stagingMu.Unlock()
		return nil
	}

	mergeStart := time.Now()
	mergedRows := b.stagedCount
	stagingID := *b.stagingTable
	stagingTableName := stagingID.ToTableId()

	mergeErr := b.runMergeQueryLocked(stagingTableName)
	if mergeErr != nil {
		b.metrics.mergeQueriesError.Add(1)
		b.stagingMu.Unlock()
		return mergeErr
	}
	b.metrics.mergeQueriesSuccess.Add(1)

	b.stagingTable = nil
	b.stagedCount = 0
	b.stagingSeq = 0
	b.stagedHasDuplicates = false
	clear(b.stagedKeys)
	b.metrics.stagedRowsCurrent.Store(0)
	b.ackStagedLocked()
	b.stagingMu.Unlock()

	mergeDur := time.Since(mergeStart)
	if lease != nil {
		lease.Finish(true, mergedRows, mergeDur)
	} else if b.coordinator != nil {
		b.coordinator.recordMergeCompletion(mergedRows, mergeDur)
	}

	b.cleanupStagingTable(stagingID)
	return nil
}

func (b *Bulk) ackStagedLocked() {
	acks := b.stagedAcks
	b.stagedAcks = nil
	b.metrics.pendingAcksCurrent.Store(0)
	var lastCommit func()
	for _, a := range acks {
		if a.ackFn != nil {
			a.ackFn()
		}
		if a.commitFn != nil {
			lastCommit = a.commitFn
		}
	}
	if len(acks) > 0 {
		b.onBatchAcked(lastCommit)
	}
}

func (b *Bulk) cleanupStagingTable(id _bq.Identifier) {
	cleanupCtx, cancel := context.WithTimeout(context.Background(), defaultCleanupTimeout)
	defer cancel()
	if err := b.bigQueryClient.DeleteTable(cleanupCtx, id); err != nil {
		logger.Log.Warn("failed to delete temporary staging table (will expire automatically)",
			"table", id.ToTableId(),
			"error", config.SanitizeCredentialsInText(err.Error()))
	}
}

func (b *Bulk) runMergeWithRetry(sql, stagingTableName string) error {
	delay := b.minRetryDelay
	attempt := 0

	for {
		if err := b.reqCtx.Err(); err != nil {
			return err
		}

		attemptCtx, span := tracer.Start(b.reqCtx, "bigquery.merge", trace.WithAttributes(
			attribute.String("bigquery.target", b.targetTable.ToTableId()),
			attribute.String("bigquery.staging", stagingTableName),
			attribute.Int("bigquery.staged_rows", b.stagedCount),
		))
		qCtx, cancel := context.WithTimeout(attemptCtx, b.queryTimeout)
		b.metrics.inFlightRequests.Add(1)
		start := time.Now()
		err := b.bigQueryClient.ExecuteQuery(qCtx, sql)
		dur := time.Since(start)
		b.metrics.inFlightRequests.Add(-1)
		cancel()
		b.metrics.mergeDuration.observe(dur.Seconds())

		if err == nil {
			span.End()
			return nil
		}

		span.RecordError(err)
		span.SetStatus(codes.Error, config.SanitizeCredentialsInText(err.Error()))
		span.End()

		if errors.Is(err, context.Canceled) || b.reqCtx.Err() == context.Canceled {
			return context.Canceled
		}
		if isSingleTableMergeSourceError(err) {
			return err
		}

		cls := classifyBigQueryError(err)
		b.metrics.recordErrorClass(cls)

		// MERGE on a deduplicated staging table is idempotent, so transient/DML conflict errors are retryable.
		if attempt < b.maxRetries && isRetryableBigQueryError(err, true) {
			attempt++
			b.metrics.retriedOperationsTotal.Add(1)
			logger.Log.Warn("retrying transient bigquery merge error",
				"target", b.targetTable.ToTableId(),
				"attempt", attempt,
				"errorClass", cls,
				"error", config.SanitizeCredentialsInText(err.Error()))
			if !sleepWithContext(b.reqCtx, jitteredBackoff(delay)) {
				return b.reqCtx.Err()
			}
			delay = min(delay*2, b.maxRetryDelay)
			continue
		}

		return fmt.Errorf("bigquery merge failed for %s: %s",
			b.targetTable.ToTableId(), config.SanitizeCredentialsInText(err.Error()))
	}
}

func (b *Bulk) insertRowsInParallel(
	ctx context.Context,
	table *bigquery.Table,
	tableName string,
	rows []_bq.Row,
	useAppendSaver bool,
	baseSeq int64,
) error {
	if len(rows) == 0 {
		return nil
	}

	maxBatch := max(b.config.MaxBatchSize, 1)
	if len(rows) <= maxBatch {
		return b.insertChunkWithRetry(ctx, table, tableName, rows, useAppendSaver, baseSeq)
	}

	chunkCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	maxWorkers := max(b.config.MaxConcurrentInserts, 1)
	sem := make(chan struct{}, maxWorkers)

	var (
		wg       sync.WaitGroup
		errMu    sync.Mutex
		firstErr error
	)

	for start := 0; start < len(rows); start += maxBatch {
		if chunkCtx.Err() != nil {
			break
		}
		end := min(start+maxBatch, len(rows))
		chunk := rows[start:end]
		chunkSeq := baseSeq + int64(start)

		sem <- struct{}{}
		wg.Add(1)
		go func(c []_bq.Row, seqOffset int64) {
			defer wg.Done()
			defer func() { <-sem }()
			if err := b.insertChunkWithRetry(chunkCtx, table, tableName, c, useAppendSaver, seqOffset); err != nil {
				errMu.Lock()
				if firstErr == nil {
					firstErr = err
					cancel()
				}
				errMu.Unlock()
			}
		}(chunk, chunkSeq)
	}

	wg.Wait()
	if firstErr != nil {
		return firstErr
	}
	return ctx.Err()
}

func (b *Bulk) toValueSavers(rows []_bq.Row, useAppendSaver bool, baseSeq int64) []bigquery.ValueSaver {
	savers := make([]bigquery.ValueSaver, len(rows))
	if useAppendSaver {
		for i := range rows {
			savers[i] = &appendRowSaver{
				row:          rows[i],
				hasEventTime: b.targetHasEventTime,
				hasOpType:    b.targetHasOpType,
			}
		}
		return savers
	}
	for i := range rows {
		savers[i] = &stagingRowSaver{
			row: rows[i],
			seq: baseSeq + int64(i) + 1,
		}
	}
	return savers
}

func (b *Bulk) insertChunkWithRetry(
	ctx context.Context,
	table *bigquery.Table,
	tableName string,
	rows []_bq.Row,
	useAppendSaver bool,
	baseSeq int64,
) error {
	savers := b.toValueSavers(rows, useAppendSaver, baseSeq)
	idempotent := !b.disableInsertID && allRowsHaveInsertID(rows)
	delay := b.minRetryDelay
	attempt := 0

	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		attemptCtx, span := tracer.Start(ctx, "bigquery.insert", trace.WithAttributes(
			attribute.String("bigquery.table", tableName),
			attribute.Int("bigquery.rows", len(rows)),
		))
		reqCtx, cancel := context.WithTimeout(attemptCtx, b.requestTimeout)
		b.metrics.inFlightRequests.Add(1)
		start := time.Now()
		err := b.bigQueryClient.Insert(reqCtx, table, savers)
		dur := time.Since(start)
		b.metrics.inFlightRequests.Add(-1)
		cancel()
		b.metrics.insertDuration.observe(dur.Seconds())

		if err == nil {
			span.End()
			b.metrics.rowsInsertedSuccess.Add(uint64(len(rows)))
			b.notifySuccess(tableName, rows)
			return nil
		}

		span.RecordError(err)
		span.SetStatus(codes.Error, config.SanitizeCredentialsInText(err.Error()))
		span.End()

		if errors.Is(err, context.Canceled) || ctx.Err() == context.Canceled {
			return context.Canceled
		}

		var pme bigquery.PutMultiError
		if errors.As(err, &pme) {
			return b.handlePutMultiError(tableName, rows, pme)
		}

		cls := classifyBigQueryError(err)
		b.metrics.recordErrorClass(cls)

		if attempt < b.maxRetries && isRetryableBigQueryError(err, idempotent) {
			attempt++
			b.metrics.retriedOperationsTotal.Add(1)
			logger.Log.Warn("retrying transient bigquery insert error",
				"table", tableName,
				"attempt", attempt,
				"errorClass", cls,
				"error", config.SanitizeCredentialsInText(err.Error()))
			if !sleepWithContext(ctx, jitteredBackoff(delay)) {
				return ctx.Err()
			}
			delay = min(delay*2, b.maxRetryDelay)
			continue
		}

		b.metrics.rowsInsertedError.Add(uint64(len(rows)))
		sanitized := fmt.Errorf("bigquery insert failed for %s: %s",
			tableName, config.SanitizeCredentialsInText(err.Error()))
		if b.sinkResponseHandler != nil {
			b.notifyError(tableName, rows, sanitized)
			return nil
		}
		return sanitized
	}
}

func (b *Bulk) handlePutMultiError(tableName string, rows []_bq.Row, pme bigquery.PutMultiError) error {
	b.metrics.recordErrorClass(errClassInvalid)

	errByIdx := make(map[int]bigquery.RowInsertionError, len(pme))
	for _, rie := range pme {
		if rie.RowIndex >= 0 && rie.RowIndex < len(rows) {
			errByIdx[rie.RowIndex] = rie
		}
	}

	var succeeded []_bq.Row
	var failed []_bq.Row
	var failedErrs []error
	for i := range rows {
		if rie, ok := errByIdx[i]; ok {
			failed = append(failed, rows[i])
			failedErrs = append(failedErrs, fmt.Errorf("bigquery row insert error (row %d): %s",
				rie.RowIndex, config.SanitizeCredentialsInText(rie.Errors.Error())))
		} else {
			succeeded = append(succeeded, rows[i])
		}
	}

	if len(succeeded) > 0 {
		b.metrics.rowsInsertedSuccess.Add(uint64(len(succeeded)))
		b.notifySuccess(tableName, succeeded)
	}

	if len(failed) > 0 {
		b.metrics.rowsInsertedError.Add(uint64(len(failed)))
		if b.sinkResponseHandler == nil {
			return failedErrs[0]
		}
		for i := range failed {
			b.metrics.sinkHandlerErrorsTotal.Add(1)
			b.sinkResponseHandler.OnError(&SinkResponseContext{
				Table: tableName,
				Row:   failed[i],
				Err:   failedErrs[i],
			})
		}
		return nil
	}

	// PutMultiError had out-of-range row indices; treat conservatively as whole-chunk failure.
	b.metrics.rowsInsertedError.Add(uint64(len(rows)))
	err := fmt.Errorf("bigquery insert multi-error for %s: %s", tableName, config.SanitizeCredentialsInText(pme.Error()))
	if b.sinkResponseHandler != nil {
		b.notifyError(tableName, rows, err)
		return nil
	}
	return err
}

func (b *Bulk) notifySuccess(tableName string, rows []_bq.Row) {
	if b.sinkResponseHandler == nil {
		return
	}
	for i := range rows {
		b.sinkResponseHandler.OnSuccess(&SinkResponseContext{
			Table: tableName,
			Row:   rows[i],
		})
	}
}

func (b *Bulk) notifyError(tableName string, rows []_bq.Row, err error) {
	if b.sinkResponseHandler == nil {
		return
	}
	for i := range rows {
		b.metrics.sinkHandlerErrorsTotal.Add(1)
		b.sinkResponseHandler.OnError(&SinkResponseContext{
			Table: tableName,
			Row:   rows[i],
			Err:   err,
		})
	}
}

func (b *Bulk) recordFlushMetrics(startedTime, latestEventTime time.Time, rowCount int, byteSize int64, ok bool) {
	dur := time.Since(startedTime)
	b.metrics.bulkRequestProcessLatencyMs.Store(dur.Milliseconds())
	b.metrics.bulkRequestSize.Store(int64(rowCount))
	b.metrics.bulkRequestByteSize.Store(byteSize)
	b.metrics.batchDuration.observe(dur.Seconds())
	b.metrics.batchSize.observe(float64(rowCount))
	b.metrics.batchBytes.observe(float64(byteSize))
	if ok {
		b.metrics.batchFlushesSuccess.Add(1)
	} else {
		b.metrics.batchFlushesError.Add(1)
	}
	if !latestEventTime.IsZero() {
		b.metrics.processLatencyMs.Store(max(time.Since(latestEventTime).Milliseconds(), 0))
	}
}

func allRowsHaveInsertID(rows []_bq.Row) bool {
	for i := range rows {
		if rows[i].InsertID == "" {
			return false
		}
	}
	return len(rows) > 0
}

func estimateRowSize(r *_bq.Row) int64 {
	if r == nil {
		return 0
	}
	size := int64(len(r.Key) + len(r.InsertID) + len(r.OperationType) + 48)
	size += estimateValueSize(r.Data, 0)
	return size
}

func estimateValueSize(v any, depth int) int64 {
	if v == nil || depth >= maxByteEstimateRecursionDepth {
		return 8
	}
	switch x := v.(type) {
	case string:
		return int64(len(x)) + 8
	case []byte:
		return int64(len(x)) + 8
	case map[string]any:
		var total int64 = 16
		for k, val := range x {
			total += int64(len(k)) + estimateValueSize(val, depth+1)
		}
		return total
	case []any:
		var total int64 = 16
		for _, elem := range x {
			total += estimateValueSize(elem, depth+1)
		}
		return total
	case []string:
		var total int64 = 16
		for _, s := range x {
			total += int64(len(s)) + 8
		}
		return total
	default:
		return 16
	}
}
