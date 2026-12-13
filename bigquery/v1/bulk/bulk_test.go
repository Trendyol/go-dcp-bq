package bulk

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/bigquery"
	_bq "github.com/Trendyol/go-dcp-bq/bigquery"
	"github.com/Trendyol/go-dcp-bq/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/googleapi"
)

type mockBQClient struct {
	mu           sync.Mutex
	columns      []string
	columnsErr   error
	createErr    error
	deleteErr    error
	insertFn     func(ctx context.Context, table *bigquery.Table, data any) error
	queryFn      func(ctx context.Context, sql string) error
	insertCalls  [][]bigquery.ValueSaver
	querySQLs    []string
	createdCount atomic.Int32
	deletedIDs   []_bq.Identifier
	closeCalls   atomic.Int32
}

func newMockBQClient() *mockBQClient {
	return &mockBQClient{
		columns: []string{config.CBKey, "name", "version"},
	}
}

func (m *mockBQClient) Insert(ctx context.Context, table *bigquery.Table, data any) error {
	if savers, ok := data.([]bigquery.ValueSaver); ok {
		cp := make([]bigquery.ValueSaver, len(savers))
		copy(cp, savers)
		m.mu.Lock()
		m.insertCalls = append(m.insertCalls, cp)
		m.mu.Unlock()
	}
	if m.insertFn != nil {
		return m.insertFn(ctx, table, data)
	}
	return nil
}

func (m *mockBQClient) BatchInsert(ctx context.Context, table *bigquery.Table, data []bigquery.ValueSaver, chunkSize int) error {
	if chunkSize <= 0 {
		chunkSize = len(data)
	}
	for i := 0; i < len(data); i += chunkSize {
		end := min(i+chunkSize, len(data))
		if err := m.Insert(ctx, table, data[i:end]); err != nil {
			return err
		}
	}
	return nil
}

func (m *mockBQClient) GetTable(projectId, datasetId, tableName string) *bigquery.Table {
	return &bigquery.Table{ProjectID: projectId, DatasetID: datasetId, TableID: tableName}
}

func (m *mockBQClient) CreateTemporaryTable(projectId, datasetId, tableName string) (*_bq.Identifier, error) {
	if m.createErr != nil {
		return nil, m.createErr
	}
	n := m.createdCount.Add(1)
	return _bq.NewIdentifier(projectId, datasetId, fmt.Sprintf("%s_stg_%d", tableName, n)), nil
}

func (m *mockBQClient) DeleteTable(_ context.Context, id _bq.Identifier) error {
	m.mu.Lock()
	m.deletedIDs = append(m.deletedIDs, id)
	m.mu.Unlock()
	return m.deleteErr
}

func (m *mockBQClient) ExecuteQuery(ctx context.Context, sql string) error {
	m.mu.Lock()
	m.querySQLs = append(m.querySQLs, sql)
	m.mu.Unlock()
	if m.queryFn != nil {
		return m.queryFn(ctx, sql)
	}
	return nil
}

func (m *mockBQClient) GetTableColumns(_ context.Context, _, _, _ string) ([]string, error) {
	if m.columnsErr != nil {
		return nil, m.columnsErr
	}
	return m.columns, nil
}

func (m *mockBQClient) Close() error {
	m.closeCalls.Add(1)
	return nil
}

type recordingHandler struct {
	mu          sync.Mutex
	initCalled  bool
	closeCalled bool
	successes   []*SinkResponseContext
	errors      []*SinkResponseContext
}

func (h *recordingHandler) OnInit(_ *SinkResponseHandlerInitContext) {
	h.mu.Lock()
	h.initCalled = true
	h.mu.Unlock()
}

func (h *recordingHandler) Close() {
	h.mu.Lock()
	h.closeCalled = true
	h.mu.Unlock()
}

func (h *recordingHandler) OnSuccess(ctx *SinkResponseContext) {
	h.mu.Lock()
	h.successes = append(h.successes, ctx)
	h.mu.Unlock()
}

func (h *recordingHandler) OnError(ctx *SinkResponseContext) {
	h.mu.Lock()
	h.errors = append(h.errors, ctx)
	h.mu.Unlock()
}

func testConfig(writeMode string, conc int) *config.Connector {
	cfg := &config.Connector{
		BigQuery: config.BigQuery{
			ProjectId: "my-gcp-project",
			DatasetId: "analytics_ds",
			TableId:   "events",
			WriteMode: writeMode,
			Bulk: config.BulkConfiguration{
				MaxBatchSize:               2,
				MaxBufferSize:              100,
				ConcurrentRequest:          conc,
				MaxConcurrentInserts:       4,
				BufferFlushTickerDuration:  time.Second,
				QueryExecuteTickerDuration: time.Hour,
				QueryExecuteThresholdCount: 10,
			},
			RetryPolicy: config.RetryPolicy{
				MaxRetries:    2,
				MinRetryDelay: time.Millisecond,
				MaxRetryDelay: 5 * time.Millisecond,
			},
		},
	}
	cfg.ApplyDefaults()
	return cfg
}

func makeRow(key string, version int, op _bq.OperationType) _bq.Row {
	return _bq.Row{
		Key:           key,
		Data:          map[string]any{config.CBKey: key, "name": "doc-" + key, "version": version},
		OperationType: op,
		EventTime:     time.Now().UTC(),
		InsertID:      fmt.Sprintf("%s:%d", key, version),
	}
}

func TestStartupValidation(t *testing.T) {
	_, err := NewWithOptions(nil, nil, Options{})
	require.Error(t, err)

	mc := newMockBQClient()
	mc.columns = []string{"name"} // missing __cb_key
	_, err = NewWithOptions(testConfig(config.WriteModeMerge, 1), nil, Options{Client: mc})
	require.Error(t, err)
	assert.Contains(t, err.Error(), config.CBKey)

	// Append mode does not require __cb_key.
	b, err := NewWithOptions(testConfig(config.WriteModeAppend, 1), nil, Options{Client: mc})
	require.NoError(t, err)
	assert.NoError(t, b.Close())

	mc.columnsErr = errors.New("not found")
	_, err = NewWithOptions(testConfig(config.WriteModeMerge, 1), nil, Options{Client: mc})
	require.Error(t, err)
}

func TestMergeMode_AckDeferredHotKeysAccumulateAndNoCloseDeadlock(t *testing.T) {
	mc := newMockBQClient()
	var commits atomic.Int32
	cfg := testConfig(config.WriteModeMerge, 1)
	cfg.Dcp.Checkpoint.Type = "manual"
	cfg.BigQuery.Bulk.QueryExecuteThresholdCount = 50

	b, err := NewWithOptions(cfg, func() { commits.Add(1) }, Options{Client: mc})
	require.NoError(t, err)

	// Batch 1: k1 (v1), k1 (v2) coalesced to 1 row + k2 (v1) => 2 staged rows (seq 1, 2), NO MERGE yet, NO ACK yet!
	var ack1, commit1 atomic.Int32
	b.ProcessBatch(
		3,
		func(i int) (time.Time, []_bq.Row) {
			switch i {
			case 0:
				return time.Now(), []_bq.Row{makeRow("k1", 1, _bq.OperationUpsert)}
			case 1:
				return time.Now(), []_bq.Row{makeRow("k1", 2, _bq.OperationUpsert)}
			default:
				return time.Now(), []_bq.Row{makeRow("k2", 1, _bq.OperationUpsert)}
			}
		},
		func() { ack1.Add(1) },
		func() { commit1.Add(1) },
	)

	assert.Equal(t, int32(0), ack1.Load(), "ack must be deferred until MERGE commits staged rows")
	assert.Equal(t, int64(2), b.SnapshotMetrics().StagedRowsCurrent)
	assert.Equal(t, int64(1), b.SnapshotMetrics().PendingAcks)
	assert.Empty(t, mc.querySQLs)

	// Batch 2: updates hot key k1 again => must NOT trigger an early MERGE; accumulates in the same staging table with seq 3!
	var ack2 atomic.Int32
	b.ProcessBatch(
		1,
		func(_ int) (time.Time, []_bq.Row) {
			return time.Now(), []_bq.Row{makeRow("k1", 3, _bq.OperationDelete)}
		},
		func() { ack2.Add(1) },
		nil,
	)

	assert.Equal(t, int32(0), ack1.Load(), "batch 1 stays staged until timer/threshold/drain MERGE")
	assert.Equal(t, int32(0), ack2.Load(), "batch 2 stays staged in the same staging table")
	assert.Equal(t, int64(3), b.SnapshotMetrics().StagedRowsCurrent)
	assert.Equal(t, int64(2), b.SnapshotMetrics().PendingAcks)
	assert.Empty(t, mc.querySQLs, "hot key updates across batches must not trigger premature MERGE")
	assert.Equal(t, int32(1), mc.createdCount.Load(), "single staging table reused across batches")

	// Verify strictly monotonic __cb_seq across staged inserts.
	require.Len(t, mc.insertCalls, 2)
	v1, _, err := mc.insertCalls[0][0].Save()
	require.NoError(t, err)
	v2, _, err := mc.insertCalls[0][1].Save()
	require.NoError(t, err)
	v3, _, err := mc.insertCalls[1][0].Save()
	require.NoError(t, err)
	assert.Equal(t, int64(1), v1[config.CBSeq])
	assert.Equal(t, int64(2), v2[config.CBSeq])
	assert.Equal(t, int64(3), v3[config.CBSeq])

	// Close() must execute ONE deduplicated ROW_NUMBER() MERGE, ack both batches, delete staging, and return WITHOUT deadlocking!
	done := make(chan error, 1)
	go func() {
		done <- b.Close()
	}()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("Bulk.Close deadlocked while executing final MERGE")
	}

	assert.Equal(t, int32(1), ack1.Load())
	assert.Equal(t, int32(1), ack2.Load())
	assert.Equal(t, int32(1), commit1.Load())
	require.Len(t, mc.querySQLs, 1)
	assert.Contains(t, mc.querySQLs[0], "ROW_NUMBER() OVER (PARTITION BY `__cb_key` ORDER BY `__cb_seq` DESC)")
	assert.Len(t, mc.deletedIDs, 1)
	assert.Equal(t, int32(0), mc.closeCalls.Load(), "externally injected client must not be closed by Close()")
	assert.Equal(t, uint64(1), b.SnapshotMetrics().MergeQueriesSuccess)
}

func TestMergeMode_SingleTableFallbackDedup(t *testing.T) {
	mc := newMockBQClient()
	mc.queryFn = func(_ context.Context, sql string) error {
		if strings.Contains(sql, "ROW_NUMBER()") {
			return errors.New("MERGE: source must be a single-table reference, got *googlesql.ResolvedProjectScan")
		}
		return nil
	}

	cfg := testConfig(config.WriteModeMerge, 1)
	cfg.BigQuery.Bulk.QueryExecuteThresholdCount = 100
	cfg.BigQuery.Bulk.QueryExecuteTickerDuration = time.Hour

	b, err := NewWithOptions(cfg, nil, Options{Client: mc})
	require.NoError(t, err)
	defer func() { _ = b.Close() }()

	// Stage duplicate key across two batches, then Drain() -> ROW_NUMBER() rejected -> dedup DELETE + direct MERGE.
	b.ProcessBatch(1, func(_ int) (time.Time, []_bq.Row) {
		return time.Now(), []_bq.Row{makeRow("dup", 1, _bq.OperationUpsert)}
	}, func() {}, nil)
	b.ProcessBatch(1, func(_ int) (time.Time, []_bq.Row) {
		return time.Now(), []_bq.Row{makeRow("dup", 2, _bq.OperationUpsert)}
	}, func() {}, nil)
	b.Drain()

	require.Len(t, mc.querySQLs, 3)
	assert.Contains(t, mc.querySQLs[0], "ROW_NUMBER()")
	assert.Contains(t, mc.querySQLs[1], "DELETE FROM")
	assert.Contains(t, mc.querySQLs[2], "MERGE INTO")
	assert.NotContains(t, mc.querySQLs[2], "ROW_NUMBER()")
	assert.Equal(t, uint64(0), b.SnapshotMetrics().MergeQueriesError)
	assert.Equal(t, uint64(1), b.SnapshotMetrics().MergeQueriesSuccess)

	// Subsequent unique-key batch uses direct MERGE directly without trying ROW_NUMBER() or running DELETE dedup.
	b.ProcessBatch(1, func(_ int) (time.Time, []_bq.Row) {
		return time.Now(), []_bq.Row{makeRow("uniq", 1, _bq.OperationUpsert)}
	}, func() {}, nil)
	b.Drain()

	require.Len(t, mc.querySQLs, 4)
	assert.Contains(t, mc.querySQLs[3], "MERGE INTO")
	assert.NotContains(t, mc.querySQLs[3], "ROW_NUMBER()")
	assert.Equal(t, uint64(2), b.SnapshotMetrics().MergeQueriesSuccess)
}

func TestMergeMode_ScheduledTickerAndDMLConflictRetry(t *testing.T) {
	mc := newMockBQClient()
	var queryAttempts atomic.Int32
	mc.queryFn = func(_ context.Context, _ string) error {
		if queryAttempts.Add(1) == 1 {
			return &googleapi.Error{
				Code:    http.StatusBadRequest,
				Message: "Could not serialize access to table due to concurrent update",
			}
		}
		return nil
	}

	cfg := testConfig(config.WriteModeMerge, 1)
	cfg.BigQuery.Bulk.QueryExecuteTickerDuration = 20 * time.Millisecond
	cfg.BigQuery.Bulk.QueryExecuteThresholdCount = 1000

	b, err := NewWithOptions(cfg, nil, Options{Client: mc})
	require.NoError(t, err)
	b.StartBulk()

	var acked atomic.Int32
	b.ProcessBatch(
		1,
		func(_ int) (time.Time, []_bq.Row) {
			return time.Now(), []_bq.Row{makeRow("k1", 1, _bq.OperationUpsert)}
		},
		func() { acked.Add(1) },
		nil,
	)

	require.Eventually(t, func() bool {
		return acked.Load() == 1
	}, 2*time.Second, 10*time.Millisecond)

	assert.Equal(t, int32(2), queryAttempts.Load())
	snap := b.SnapshotMetrics()
	assert.Equal(t, uint64(1), snap.RetriedOperationsTotal)
	assert.Equal(t, uint64(1), snap.ErrorsByClass[errClassConflict])
	assert.NoError(t, b.Close())
}

func TestPreCanceledContextNeverAcks(t *testing.T) {
	for _, mode := range []string{config.WriteModeMerge, config.WriteModeAppend} {
		t.Run(mode, func(t *testing.T) {
			mc := newMockBQClient()
			b, err := NewWithOptions(testConfig(mode, 1), nil, Options{Client: mc})
			require.NoError(t, err)
			defer func() { _ = b.Close() }()

			b.Cancel()
			var acked atomic.Int32
			b.ProcessBatch(
				1,
				func(_ int) (time.Time, []_bq.Row) {
					return time.Now(), []_bq.Row{makeRow("k1", 1, _bq.OperationUpsert)}
				},
				func() { acked.Add(1) },
				nil,
			)
			assert.Equal(t, int32(0), acked.Load())
			assert.Empty(t, mc.insertCalls)

			// Canceled during mapping of an empty batch — must NEVER ack.
			b2, err := NewWithOptions(testConfig(mode, 1), nil, Options{Client: mc})
			require.NoError(t, err)
			defer func() { _ = b2.Close() }()

			var emptyAcked atomic.Int32
			b2.ProcessBatch(
				1,
				func(_ int) (time.Time, []_bq.Row) {
					b2.Cancel()
					return time.Now(), nil
				},
				func() { emptyAcked.Add(1) },
				nil,
			)
			assert.Equal(t, int32(0), emptyAcked.Load())
		})
	}
}

func TestPutMultiError_SinkResponseHandlerAndIdempotencyGatedRetries(t *testing.T) {
	t.Run("PutMultiError without handler fails fatally without acking", func(t *testing.T) {
		mc := newMockBQClient()
		mc.insertFn = func(_ context.Context, _ *bigquery.Table, _ any) error {
			return bigquery.PutMultiError{
				{RowIndex: 0, Errors: bigquery.MultiError{errors.New("invalid schema")}},
			}
		}

		b, err := NewWithOptions(testConfig(config.WriteModeAppend, 1), nil, Options{Client: mc})
		require.NoError(t, err)
		defer func() { _ = b.Close() }()

		var acked atomic.Int32
		assert.Panics(t, func() {
			b.ProcessBatch(
				1,
				func(_ int) (time.Time, []_bq.Row) {
					return time.Now(), []_bq.Row{makeRow("bad", 1, _bq.OperationUpsert)}
				},
				func() { acked.Add(1) },
				nil,
			)
		})
		assert.Equal(t, int32(0), acked.Load())
	})

	t.Run("PutMultiError with SinkResponseHandler isolates failed rows", func(t *testing.T) {
		mc := newMockBQClient()
		mc.insertFn = func(_ context.Context, _ *bigquery.Table, _ any) error {
			return bigquery.PutMultiError{
				{RowIndex: 1, Errors: bigquery.MultiError{errors.New("bad row value")}},
			}
		}

		handler := &recordingHandler{}
		cfg := testConfig(config.WriteModeAppend, 1)
		cfg.BigQuery.Bulk.MaxBatchSize = 10
		b, err := NewWithOptions(cfg, nil, Options{Client: mc, SinkResponseHandler: handler})
		require.NoError(t, err)
		assert.True(t, handler.initCalled)

		var acked atomic.Int32
		b.ProcessBatch(
			2,
			func(i int) (time.Time, []_bq.Row) {
				return time.Now(), []_bq.Row{makeRow(fmt.Sprintf("k%d", i), 1, _bq.OperationUpsert)}
			},
			func() { acked.Add(1) },
			nil,
		)
		assert.Equal(t, int32(1), acked.Load())
		assert.Len(t, handler.successes, 1)
		assert.Len(t, handler.errors, 1)
		assert.Equal(t, uint64(1), b.SnapshotMetrics().SinkHandlerErrorsTotal)

		assert.NoError(t, b.Close())
		assert.True(t, handler.closeCalled)
	})

	t.Run("disableInsertId gates ambiguous io.EOF retries while allowing 429 rate limit retries", func(t *testing.T) {
		mc := newMockBQClient()
		var calls atomic.Int32
		mc.insertFn = func(_ context.Context, _ *bigquery.Table, _ any) error {
			calls.Add(1)
			return io.EOF
		}
		cfg := testConfig(config.WriteModeAppend, 1)
		cfg.BigQuery.DisableInsertID = true
		b, err := NewWithOptions(cfg, nil, Options{Client: mc})
		require.NoError(t, err)
		defer func() { _ = b.Close() }()

		assert.Panics(t, func() {
			b.ProcessBatch(
				1,
				func(_ int) (time.Time, []_bq.Row) {
					return time.Now(), []_bq.Row{makeRow("k1", 1, _bq.OperationUpsert)}
				},
				func() {},
				nil,
			)
		})
		assert.Equal(t, int32(1), calls.Load(), "must not retry ambiguous io.EOF when insertId is disabled")

		// Unambiguous 429 rate limit IS retried even with DisableInsertID.
		var rlCalls atomic.Int32
		mc.insertFn = func(_ context.Context, _ *bigquery.Table, _ any) error {
			if rlCalls.Add(1) == 1 {
				return &googleapi.Error{Code: http.StatusTooManyRequests, Message: "rateLimitExceeded"}
			}
			return nil
		}
		var acked atomic.Int32
		b.ProcessBatch(
			1,
			func(_ int) (time.Time, []_bq.Row) {
				return time.Now(), []_bq.Row{makeRow("k2", 1, _bq.OperationUpsert)}
			},
			func() { acked.Add(1) },
			nil,
		)
		assert.Equal(t, int32(1), acked.Load())
		assert.Equal(t, int32(2), rlCalls.Load())
	})
}

func TestAppendMode_AsyncPipelineOrderingFIFOAndPendingAckBackpressure(t *testing.T) {
	headStarted := make(chan struct{})
	releaseHead := make(chan struct{})

	var (
		mu       sync.Mutex
		ackOrder []int
	)

	mc := newMockBQClient()
	mc.columns = []string{config.CBKey, "name", config.EventTime, config.OperationType}
	mc.insertFn = func(_ context.Context, _ *bigquery.Table, data any) error {
		savers := data.([]bigquery.ValueSaver)
		vals, _, _ := savers[0].Save()
		if vals[config.CBKey] == "head" {
			close(headStarted)
			<-releaseHead
		}
		return nil
	}

	// concurrentRequest=2 => maxPendingAcks=4.
	cfg := testConfig(config.WriteModeAppend, 2)
	b, err := NewWithOptions(cfg, nil, Options{Client: mc})
	require.NoError(t, err)
	defer func() { _ = b.Close() }()

	// Submit blocking head batch.
	b.ProcessBatch(
		1,
		func(_ int) (time.Time, []_bq.Row) {
			return time.Now(), []_bq.Row{makeRow("head", 1, _bq.OperationUpsert)}
		},
		func() { mu.Lock(); ackOrder = append(ackOrder, 0); mu.Unlock() },
		nil,
	)
	<-headStarted

	// Fill remaining 3 pendingAcks slots with distinct keys (complete immediately, held behind head).
	for i := 1; i <= 3; i++ {
		idx := i
		b.ProcessBatch(
			1,
			func(_ int) (time.Time, []_bq.Row) {
				return time.Now(), []_bq.Row{makeRow(fmt.Sprintf("fill-%d", idx), 1, _bq.OperationUpsert)}
			},
			func() { mu.Lock(); ackOrder = append(ackOrder, idx); mu.Unlock() },
			nil,
		)
	}

	require.Eventually(t, func() bool {
		return b.SnapshotMetrics().PendingAcks == 4
	}, 2*time.Second, 5*time.Millisecond)

	// Next empty batch must block on pendingAcks backpressure until head finishes!
	emptyDone := make(chan struct{})
	go func() {
		b.ProcessBatch(
			1,
			func(_ int) (time.Time, []_bq.Row) { return time.Now(), nil },
			func() { mu.Lock(); ackOrder = append(ackOrder, 4); mu.Unlock() },
			nil,
		)
		close(emptyDone)
	}()

	require.Eventually(t, func() bool {
		return b.SnapshotMetrics().SlotWaitsTotal >= 1
	}, 2*time.Second, 5*time.Millisecond)

	select {
	case <-emptyDone:
		t.Fatal("submitEmpty should block while pendingAcks is at capacity")
	case <-time.After(30 * time.Millisecond):
	}

	close(releaseHead)
	select {
	case <-emptyDone:
	case <-time.After(2 * time.Second):
		t.Fatal("submitEmpty did not unblock after head completed")
	}
	b.Drain()

	assert.Equal(t, []int{0, 1, 2, 3, 4}, ackOrder)
	assert.Equal(t, int64(0), b.SnapshotMetrics().PendingAcks)
}

func TestRetryHelpersLegacyAddActionsAndMetrics(t *testing.T) {
	assert.Equal(t, "", classifyBigQueryError(nil))
	assert.Equal(t, errClassTimeout, classifyBigQueryError(context.DeadlineExceeded))
	assert.Equal(t, errClassInvalid, classifyBigQueryError(bigquery.PutMultiError{}))
	assert.Equal(t, errClassRateLimit, classifyBigQueryError(&googleapi.Error{Code: 429}))
	assert.Equal(t, errClassAuth, classifyBigQueryError(&googleapi.Error{Code: 403}))
	assert.Equal(t, errClassInvalid, classifyBigQueryError(&googleapi.Error{Code: 404}))
	assert.Equal(t, errClassConflict, classifyBigQueryError(&googleapi.Error{Code: 409}))
	assert.Equal(t, errClassTimeout, classifyBigQueryError(&googleapi.Error{Code: 504}))
	assert.Equal(t, errClassUnavailable, classifyBigQueryError(&googleapi.Error{Code: 503}))
	assert.Equal(t, errClassUnavailable, classifyBigQueryError(io.EOF))
	assert.Equal(t, errClassRateLimit, classifyBigQueryError(errors.New("quota exceeded")))
	assert.Equal(t, errClassAuth, classifyBigQueryError(errors.New("unauthorized credential")))
	assert.Equal(t, errClassInvalid, classifyBigQueryError(errors.New("schema mismatch invalid")))
	assert.Equal(t, errClassTimeout, classifyBigQueryError(errors.New("request timeout")))
	assert.Equal(t, errClassConflict, classifyBigQueryError(errors.New("concurrent update")))
	assert.Equal(t, errClassOther, classifyBigQueryError(errors.New("something else")))

	timeoutNet := &net.DNSError{IsTimeout: true}
	assert.Equal(t, errClassTimeout, classifyBigQueryError(timeoutNet))
	assert.True(t, isRetryableBigQueryError(timeoutNet, true))
	assert.False(t, isRetryableBigQueryError(timeoutNet, false))
	assert.False(t, isRetryableBigQueryError(context.Canceled, true))
	assert.True(t, isRetryableBigQueryError(&googleapi.Error{
		Code:   400,
		Errors: []googleapi.ErrorItem{{Reason: "rateLimitExceeded"}},
	}, false))
	assert.True(t, isRetryableBigQueryError(&googleapi.Error{
		Code:   500,
		Errors: []googleapi.ErrorItem{{Reason: "backendError"}},
	}, true))

	for range 20 {
		d := jitteredBackoff(100 * time.Millisecond)
		assert.GreaterOrEqual(t, d, 80*time.Millisecond)
		assert.LessOrEqual(t, d, 120*time.Millisecond)
	}
	assert.Equal(t, time.Millisecond, jitteredBackoff(time.Millisecond))

	assert.True(t, sleepWithContext(context.Background(), 0))
	assert.True(t, sleepWithContext(context.Background(), time.Millisecond))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	assert.False(t, sleepWithContext(ctx, time.Second))

	// Legacy AddActions & parallel chunk insert + GetMetric + estimateRowSize
	mc := newMockBQClient()
	cfg := testConfig(config.WriteModeAppend, 1)
	cfg.BigQuery.Bulk.MaxBatchSize = 2
	b, err := NewWithOptions(cfg, nil, Options{Client: mc})
	require.NoError(t, err)

	b.PrepareStartRebalancing()
	require.Error(t, b.AddActions(nil, time.Now(), []_bq.Row{makeRow("r", 1, _bq.OperationUpsert)}))
	b.PrepareEndRebalancing()

	rows := []_bq.Row{
		{
			Key: "a", OperationType: _bq.OperationUpsert, InsertID: "a:1",
			Data: map[string]any{config.CBKey: "a", "tags": []string{"x", "y"}, "raw": []byte("abc"), "nested": map[string]any{"arr": []any{1, "z"}}},
		},
		makeRow("b", 1, _bq.OperationUpsert),
		makeRow("c", 1, _bq.OperationUpsert),
	}
	require.NoError(t, b.AddActions(nil, time.Now().Add(-5*time.Millisecond), rows))
	assert.Len(t, mc.insertCalls, 2)
	assert.NotNil(t, b.GetMetric())
	assert.NoError(t, b.Close())
	require.Error(t, b.AddActions(nil, time.Now(), rows))
}

func TestBulkLifecycleErrorsMergeDrainAndParallelInserts(t *testing.T) {
	t.Run("nil bulk snapshots empty metrics cleanly", func(t *testing.T) {
		var nilBulk *Bulk
		snap := nilBulk.SnapshotMetrics()
		assert.Equal(t, uint64(0), snap.RowsInsertedSuccess)
		assert.Equal(t, uint64(0), snap.InsertDuration.Count)
		assert.Nil(t, nilBulk.GetClient())
		assert.NotNil(t, nilBulk.GetMetric())
		assert.Nil(t, nilBulk.TakeFatalErr())
		assert.True(t, nilBulk.IsClosed())
		assert.True(t, nilBulk.IsStopping())
	})

	t.Run("NewWithOptions validation and missing key column guards", func(t *testing.T) {
		_, err := NewWithOptions(nil, nil, Options{Client: newMockBQClient()})
		require.Error(t, err)

		badCfg := testConfig(config.WriteModeMerge, 1)
		badCfg.BigQuery.WriteMode = "invalid-mode"
		_, err = NewWithOptions(badCfg, nil, Options{Client: newMockBQClient()})
		require.Error(t, err)

		// Missing __cb_key column in merge mode must fail fast.
		mcNoKey := newMockBQClient()
		mcNoKey.columns = []string{"name"}
		_, err = NewWithOptions(testConfig(config.WriteModeMerge, 1), nil, Options{Client: mcNoKey})
		require.Error(t, err)
	})

	t.Run("merge mode Drain flushes staged rows and supports manual commit and helpers", func(t *testing.T) {
		mc := newMockBQClient()
		cfg := testConfig(config.WriteModeMerge, 1)
		cfg.BigQuery.Bulk.QueryExecuteTickerDuration = time.Hour
		cfg.Dcp.Checkpoint.Type = "manual"
		var commits atomic.Int32
		b, err := NewWithOptions(cfg, func() { commits.Add(1) }, Options{
			Client: mc,
		})
		require.NoError(t, err)
		b.StartBulk()

		b.RecordMapperDuration(2 * time.Millisecond)
		b.RecordSkippedEvents(3)
		assert.Equal(t, mc, b.GetClient())

		var acked atomic.Int32
		// Empty batch in merge mode with no staged rows acks immediately.
		b.ProcessBatch(1, func(_ int) (time.Time, []_bq.Row) { return time.Now(), nil }, func() { acked.Add(1) }, nil)
		assert.Equal(t, int32(1), acked.Load())

		// Stage a row, then verify empty batch with staged rows defers ack until Drain().
		b.ProcessBatch(
			1,
			func(_ int) (time.Time, []_bq.Row) {
				return time.Now(), []_bq.Row{makeRow("k1", 1, _bq.OperationUpsert)}
			},
			func() { acked.Add(1) },
			nil,
		)
		b.ProcessBatch(1, func(_ int) (time.Time, []_bq.Row) { return time.Now(), nil }, func() { acked.Add(1) }, nil)
		assert.Equal(t, int32(1), acked.Load(), "staged + trailing empty batch should wait for MERGE")

		b.Drain()
		assert.Equal(t, int32(3), acked.Load(), "Drain must MERGE staged rows and ack all deferred batches")
		assert.GreaterOrEqual(t, commits.Load(), int32(1))

		snap := b.SnapshotMetrics()
		assert.Equal(t, uint64(3), snap.SkippedEventsTotal)
		assert.Equal(t, uint64(1), snap.MapperDuration.Count)
		assert.Equal(t, uint64(1), snap.MergeQueriesSuccess)

		b.MarkExplicitClose()
		b.MarkShuttingDown()
		assert.True(t, b.IsStopping())
		require.NoError(t, b.Close())
		assert.True(t, b.IsClosed())
	})

	t.Run("merge and insert failures trigger SinkResponseHandler OnError and record fatal error", func(t *testing.T) {
		mc := newMockBQClient()
		mc.queryFn = func(_ context.Context, _ string) error {
			return &googleapi.Error{Code: http.StatusForbidden, Message: "accessDenied"}
		}
		var errCount atomic.Int32
		handler := &recordingSinkHandler{onErr: func(_ *SinkResponseContext) { errCount.Add(1) }}
		cfg := testConfig(config.WriteModeMerge, 1)
		cfg.BigQuery.Bulk.QueryExecuteTickerDuration = time.Hour
		cfg.BigQuery.Bulk.QueryExecuteThresholdCount = 2

		b, err := NewWithOptions(cfg, nil, Options{
			Client:              mc,
			SinkResponseHandler: handler,
		})
		require.NoError(t, err)
		b.StartBulk()

		b.ProcessBatch(
			1,
			func(_ int) (time.Time, []_bq.Row) {
				return time.Now(), []_bq.Row{makeRow("k1", 1, _bq.OperationUpsert)}
			},
			func() {},
			nil,
		)
		// Reaching QueryExecuteThresholdCount triggers MERGE which fails permanently with 403 and panics on non-shutdown fatal error.
		assert.Panics(t, func() {
			b.ProcessBatch(
				1,
				func(_ int) (time.Time, []_bq.Row) {
					return time.Now(), []_bq.Row{makeRow("k1", 2, _bq.OperationUpsert)}
				},
				func() {},
				nil,
			)
		})
		// Insert error notifies SinkResponseHandler.OnError for each row.
		b.notifyError("proj.ds.tbl", []_bq.Row{makeRow("k2", 1, _bq.OperationUpsert)}, errors.New("insert denied"))
		assert.Equal(t, int32(1), errCount.Load())
		b.recordMergeFatal(errors.New("merge failed"))
		assert.NotNil(t, b.TakeFatalErr())
		assert.Nil(t, b.TakeFatalErr(), "TakeFatalErr clears stored error after first read")
		_ = b.Close()
	})

	t.Run("parallel chunk insert fans out and cancels siblings on error", func(t *testing.T) {
		mc := newMockBQClient()
		var calls atomic.Int32
		mc.insertFn = func(_ context.Context, _ *bigquery.Table, _ any) error {
			if calls.Add(1) == 2 {
				return &googleapi.Error{Code: http.StatusBadRequest, Message: "bad schema"}
			}
			return nil
		}
		cfg := testConfig(config.WriteModeAppend, 1)
		cfg.BigQuery.Bulk.MaxBatchSize = 2
		cfg.BigQuery.Bulk.MaxConcurrentInserts = 3
		cfg.BigQuery.RetryPolicy.MaxRetries = 0

		b, err := NewWithOptions(cfg, nil, Options{Client: mc})
		require.NoError(t, err)
		defer func() { _ = b.Close() }()

		rows := make([]_bq.Row, 0, 8)
		for i := range 8 {
			rows = append(rows, makeRow(fmt.Sprintf("k-%d", i), i+1, _bq.OperationUpsert))
		}
		err = b.insertRowsInParallel(context.Background(), mc.GetTable("proj", "ds", "tbl"), "proj.ds.tbl", rows, false, 0)
		require.Error(t, err)
	})

	t.Run("async append key conflict serialization, error shutdown, and panic recovery", func(t *testing.T) {
		headStarted := make(chan struct{})
		releaseHead := make(chan struct{})
		var (
			mu    sync.Mutex
			order []string
		)
		mc := newMockBQClient()
		mc.columns = []string{config.CBKey, "name", config.EventTime, config.OperationType}
		mc.insertFn = func(_ context.Context, _ *bigquery.Table, data any) error {
			savers := data.([]bigquery.ValueSaver)
			vals, _, _ := savers[0].Save()
			name, _ := vals["name"].(string)
			if name == "v1" {
				close(headStarted)
				<-releaseHead
			}
			mu.Lock()
			order = append(order, name)
			mu.Unlock()
			return nil
		}

		cfg := testConfig(config.WriteModeAppend, 2)
		b, err := NewWithOptions(cfg, nil, Options{Client: mc})
		require.NoError(t, err)

		rowV1 := makeRow("same-key", 1, _bq.OperationUpsert)
		rowV1.Data["name"] = "v1"
		rowV2 := makeRow("same-key", 2, _bq.OperationUpsert)
		rowV2.Data["name"] = "v2"

		b.ProcessBatch(1, func(_ int) (time.Time, []_bq.Row) { return time.Now(), []_bq.Row{rowV1} }, func() {}, nil)
		<-headStarted

		conflictDone := make(chan struct{})
		go func() {
			b.ProcessBatch(1, func(_ int) (time.Time, []_bq.Row) { return time.Now(), []_bq.Row{rowV2} }, func() {}, nil)
			close(conflictDone)
		}()

		require.Eventually(t, func() bool {
			return b.SnapshotMetrics().KeyConflictWaitsTotal >= 1
		}, 2*time.Second, 5*time.Millisecond)

		close(releaseHead)
		<-conflictDone
		b.Drain()
		assert.Equal(t, []string{"v1", "v2"}, order)

		// Exercise SinkResponseHandler.OnError isolation in async append mode.
		mc.insertFn = func(_ context.Context, _ *bigquery.Table, _ any) error {
			return &googleapi.Error{Code: http.StatusForbidden, Message: "denied"}
		}
		var errSeen atomic.Int32
		b.sinkResponseHandler = &recordingSinkHandler{onErr: func(_ *SinkResponseContext) { errSeen.Add(1) }}
		b.ProcessBatch(1, func(_ int) (time.Time, []_bq.Row) {
			return time.Now(), []_bq.Row{makeRow("err-handled", 1, _bq.OperationUpsert)}
		}, func() {}, nil)
		b.Drain()
		assert.Equal(t, int32(1), errSeen.Load())
		assert.Nil(t, b.pipeline.drainErr())

		// Without SinkResponseHandler, permanent insert error propagates to pipeline fatalErr.
		b.sinkResponseHandler = nil
		b.ProcessBatch(1, func(_ int) (time.Time, []_bq.Row) {
			return time.Now(), []_bq.Row{makeRow("err-fatal", 1, _bq.OperationUpsert)}
		}, func() {}, nil)
		require.Eventually(t, func() bool {
			return b.pipeline.drainErr() != nil
		}, 2*time.Second, 5*time.Millisecond)
		b.Cancel()
		assert.NoError(t, b.Close())
	})

	t.Run("executeAppendBatchSafe recovers panic into error", func(t *testing.T) {
		mc := newMockBQClient()
		mc.insertFn = func(_ context.Context, _ *bigquery.Table, _ any) error {
			panic("boom")
		}
		cfg := testConfig(config.WriteModeAppend, 2)
		b, err := NewWithOptions(cfg, nil, Options{Client: mc})
		require.NoError(t, err)
		defer func() { _ = b.Close() }()

		panicVal, canceled := b.executeAppendBatchSafe([]_bq.Row{makeRow("p", 1, _bq.OperationUpsert)}, 64, time.Now())
		assert.Equal(t, "boom", panicVal)
		assert.False(t, canceled)
	})

	t.Run("metrics error class counters and retry edge cases", func(t *testing.T) {
		m := newBulkMetrics()
		for _, cls := range []string{errClassTimeout, errClassRateLimit, errClassConflict, errClassUnavailable, errClassAuth, errClassInvalid, errClassOther, ""} {
			m.recordErrorClass(cls)
		}
		assert.Equal(t, uint64(1), m.errTimeout.Load())
		assert.Equal(t, uint64(1), m.errRateLimit.Load())
		assert.Equal(t, uint64(1), m.errConflict.Load())
		assert.Equal(t, uint64(1), m.errUnavailable.Load())
		assert.Equal(t, uint64(1), m.errAuth.Load())
		assert.Equal(t, uint64(1), m.errInvalid.Load())
		assert.Equal(t, uint64(2), m.errOther.Load())

		assert.False(t, isRetryableBigQueryError(nil, true))
		assert.False(t, isRetryableBigQueryError(bigquery.PutMultiError{}, true))
		assert.False(t, isRetryableBigQueryError(&googleapi.Error{Code: 404}, true))
		assert.True(t, isRetryableBigQueryError(&googleapi.Error{Code: 408}, true))
		assert.True(t, isUnambiguousPreExecBigQueryError(&googleapi.Error{Code: 429}))
		assert.True(t, isUnambiguousPreExecBigQueryError(&googleapi.Error{Code: 503, Errors: []googleapi.ErrorItem{{Reason: "quotaExceeded"}}}))
		assert.False(t, isUnambiguousPreExecBigQueryError(context.Canceled))
		assert.Equal(t, time.Duration(0), jitteredBackoff(0))
	})
}

type recordingSinkHandler struct {
	onSuccess func(*SinkResponseContext)
	onErr     func(*SinkResponseContext)
}

func (h *recordingSinkHandler) OnSuccess(ctx *SinkResponseContext) {
	if h.onSuccess != nil {
		h.onSuccess(ctx)
	}
}

func (h *recordingSinkHandler) OnError(ctx *SinkResponseContext) {
	if h.onErr != nil {
		h.onErr(ctx)
	}
}
