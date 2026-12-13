package dcpbq

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/bigquery"
	"github.com/Trendyol/go-dcp"
	_bq "github.com/Trendyol/go-dcp-bq/bigquery"
	"github.com/Trendyol/go-dcp-bq/config"
	"github.com/Trendyol/go-dcp-bq/mapper"
	dcpConfig "github.com/Trendyol/go-dcp/config"
	dcpCouchbase "github.com/Trendyol/go-dcp/couchbase"
	md "github.com/Trendyol/go-dcp/metadata"
	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/storage"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeDcp struct {
	mu           sync.Mutex
	cfg          *dcpConfig.Dcp
	eventHandler models.EventHandler
	collectors   []prometheus.Collector
	meta         md.Metadata
	startFn      func()
	closeCalled  atomic.Int32
	commitCalled atomic.Int32
	readyCh      chan struct{}
}

func newFakeDcp(cfg *dcpConfig.Dcp) *fakeDcp {
	ch := make(chan struct{})
	close(ch)
	return &fakeDcp{cfg: cfg, readyCh: ch}
}

func (f *fakeDcp) WaitUntilReady() chan struct{} { return f.readyCh }
func (f *fakeDcp) Start() {
	if f.startFn != nil {
		f.startFn()
	}
}

func (f *fakeDcp) Close() {
	f.closeCalled.Add(1)
	f.mu.Lock()
	cols := append([]prometheus.Collector(nil), f.collectors...)
	f.mu.Unlock()
	for _, col := range cols {
		if closer, ok := col.(interface{ Close() }); ok {
			closer.Close()
		}
	}
}

func (f *fakeDcp) Commit()                                         { f.commitCalled.Add(1) }
func (f *fakeDcp) GetConfig() *dcpConfig.Dcp                       { return f.cfg }
func (f *fakeDcp) GetClient() dcpCouchbase.Client                  { return nil }
func (f *fakeDcp) GetVersion() *dcpCouchbase.Version               { return nil }
func (f *fakeDcp) SetSystemEventHandler(models.SystemEventHandler) {}
func (f *fakeDcp) SetEventHandler(h models.EventHandler) {
	f.mu.Lock()
	f.eventHandler = h
	f.mu.Unlock()
}

func (f *fakeDcp) SetMetadata(m md.Metadata) {
	f.mu.Lock()
	f.meta = m
	f.mu.Unlock()
}

func (f *fakeDcp) SetMetricCollectors(c ...prometheus.Collector) {
	f.mu.Lock()
	f.collectors = append(f.collectors, c...)
	f.mu.Unlock()
}

type fakeMetadata struct{ md.Metadata }

type fakeBQClient struct {
	mu       sync.Mutex
	inserts  int
	merges   int
	insertFn func(ctx context.Context) error
	queryFn  func(ctx context.Context, sql string) error
}

func (f *fakeBQClient) Insert(ctx context.Context, _ *bigquery.Table, _ any) error {
	f.mu.Lock()
	f.inserts++
	fn := f.insertFn
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx)
	}
	return nil
}

func (f *fakeBQClient) BatchInsert(_ context.Context, _ *bigquery.Table, _ []bigquery.ValueSaver, _ int) error {
	return nil
}

func (f *fakeBQClient) GetTable(p, d, t string) *bigquery.Table {
	return &bigquery.Table{ProjectID: p, DatasetID: d, TableID: t}
}

func (f *fakeBQClient) CreateTemporaryTable(p, d, t string) (*_bq.Identifier, error) {
	return _bq.NewIdentifier(p, d, t+"_stg"), nil
}

func (f *fakeBQClient) DeleteTable(_ context.Context, _ _bq.Identifier) error { return nil }

func (f *fakeBQClient) ExecuteQuery(ctx context.Context, sql string) error {
	f.mu.Lock()
	f.merges++
	fn := f.queryFn
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, sql)
	}
	return nil
}

func (f *fakeBQClient) GetTableColumns(_ context.Context, _, _, _ string) ([]string, error) {
	return []string{config.CBKey, "name"}, nil
}

func (f *fakeBQClient) Close() error { return nil }

func TestConfigLoadingAndSafeYAMLEnvExpansion(t *testing.T) {
	t.Setenv("BQ_TEST_PROJ", "my-gcp-proj")
	t.Setenv("BQ_TEST_CRED", "line1: a\nline2: injected")
	t.Setenv("BQ_TEST_BATCH", "250")

	yamlContent := `
bucketName: mybucket
bigQuery:
  projectId: ${BQ_TEST_PROJ}
  datasetId: analytics
  tableId: events
  credentialsJson: "${BQ_TEST_CRED}"
  bulk:
    maxBatchSize: ${BQ_TEST_BATCH}
`
	cfgPath := filepath.Join(t.TempDir(), "config.yml")
	require.NoError(t, os.WriteFile(cfgPath, []byte(yamlContent), 0o600))

	cfg, err := newConfig(cfgPath)
	require.NoError(t, err)
	assert.Equal(t, "my-gcp-proj", cfg.BigQuery.ProjectId)
	assert.Equal(t, "line1: a\nline2: injected", cfg.BigQuery.CredentialsJSON)
	assert.Equal(t, 250, cfg.BigQuery.Bulk.MaxBatchSize)

	_, err = newConfig(filepath.Join(t.TempDir(), "missing.yml"))
	require.Error(t, err)

	var nilCfg *config.Connector
	_, err = newConfig(nilCfg)
	require.Error(t, err)

	_, err = newConfig(42)
	require.Error(t, err)

	orig := config.Connector{BigQuery: config.BigQuery{ProjectId: "p", DatasetId: "d", TableId: "t"}}
	cp, err := newConfig(orig)
	require.NoError(t, err)
	cp.BigQuery.TableId = "mutated"
	assert.Equal(t, "t", orig.BigQuery.TableId)

	cp2, err := newConfig(&orig)
	require.NoError(t, err)
	assert.Equal(t, "t", cp2.BigQuery.TableId)
}

func TestConnectorLifecycleAndBuilderOptions(t *testing.T) {
	baseCfg := func() config.Connector {
		return config.Connector{
			BigQuery: config.BigQuery{
				ProjectId: "p1",
				DatasetId: "d1",
				TableId:   "t1",
				WriteMode: config.WriteModeMerge,
				Bulk: config.BulkConfiguration{
					QueryExecuteThresholdCount: 10,
					QueryExecuteTickerDuration: time.Hour,
				},
			},
		}
	}

	t.Run("builder validations and partial build cleanup", func(t *testing.T) {
		_, err := NewConnectorBuilder(baseCfg()).SetBigqueryAPIVersion(_bq.APIVersion(99)).Build()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "unsupported bigquery api version")

		_, err = NewConnectorBuilder(baseCfg()).SetMapper(nil).Build()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "mapper cannot be nil")

		badMeta := baseCfg()
		badMeta.Dcp.Metadata.Type = "unknown"
		_, err = NewConnectorBuilder(badMeta).SetBigQueryClient(&fakeBQClient{}).Build()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "unsupported metadata type")

		fd := newFakeDcp(&dcpConfig.Dcp{})
		_, err = newConnector(baseCfg(), connectorOptions{
			bqAPIVersion: _bq.V1,
			bqClient:     &fakeBQClient{},
			mdFunc:       func(_ dcpCouchbase.Client) md.Metadata { return nil },
			newDcpClientFn: func(*dcpConfig.Dcp, *config.Connector, int, *connector, connectorOptions) (dcp.Dcp, error) {
				return fd, nil
			},
		})
		require.Error(t, err)
		assert.Equal(t, int32(1), fd.closeCalled.Load())
	})

	t.Run("mapper, DcpEventHandler, Start, and Close", func(t *testing.T) {
		bq := &fakeBQClient{}
		var fd *fakeDcp
		var created *connector

		cfg := baseCfg()
		cfg.Dcp.Checkpoint.Type = "manual"
		l := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))

		c, err := newConnector(cfg, connectorOptions{
			bqAPIVersion: _bq.V1,
			bqClient:     bq,
			md:           fakeMetadata{},
			customLogger: l,
			loggerSet:    true,
			newDcpClientFn: func(dcpCfg *dcpConfig.Dcp, _ *config.Connector, _ int, conn *connector, _ connectorOptions) (dcp.Dcp, error) {
				assert.Equal(t, dcpConfig.MetadataTypeNoop, dcpCfg.Metadata.Type)
				fd = newFakeDcp(dcpCfg)
				created = conn
				return fd, nil
			},
		})
		require.NoError(t, err)
		require.NotNil(t, c.GetBulk())
		assert.Equal(t, bq, c.GetBigQueryClient())
		assert.Nil(t, c.GetDcpClient())

		require.NoError(t, created.handleBatch(&models.Batch{
			Items: []models.BatchItem{
				{Kind: models.BatchEventMutation, Key: []byte("k1"), Value: []byte(`{"name":"alice"}`), EventTime: time.Now()},
				{Kind: models.BatchEventDeletion, Key: []byte("k2"), EventTime: time.Now()},
				{Kind: models.BatchEventExpiration, Key: []byte("k3"), EventTime: time.Now()},
				{Kind: models.BatchEventKind(99), Key: []byte("skip")},
			},
		}))

		// Mapper error propagates cleanly without acking.
		require.Error(t, created.handleBatch(&models.Batch{
			Items: []models.BatchItem{
				{Kind: models.BatchEventMutation, Key: []byte("bad"), Value: []byte(`{invalid`), EventTime: time.Now()},
			},
		}))

		// Rebalance hooks trigger Drain (MERGE) + FlushPendingCommit.
		fd.eventHandler.BeforeRebalanceStart()
		fd.eventHandler.AfterRebalanceStart()
		fd.eventHandler.BeforeRebalanceEnd()
		fd.eventHandler.AfterRebalanceEnd()
		fd.eventHandler.BeforeStreamStop()
		fd.eventHandler.AfterStreamStop()
		fd.eventHandler.BeforeStreamStart()
		fd.eventHandler.AfterStreamStart()

		assert.Equal(t, 1, bq.inserts)
		assert.Equal(t, 1, bq.merges)
		assert.Equal(t, uint64(1), c.GetBulk().SnapshotMetrics().SkippedEventsTotal)

		c.Start()
		c.Close()
		c.Close()
		assert.Equal(t, int32(1), fd.closeCalled.Load())
	})

	t.Run("BatchMapper handles extra entries and errors", func(t *testing.T) {
		bq := &fakeBQClient{}
		var created *connector

		c, err := newConnector(baseCfg(), connectorOptions{
			bqAPIVersion: _bq.V1,
			bqClient:     bq,
			batchMapper: func(batch *models.Batch) ([][]_bq.Row, error) {
				if string(batch.Items[0].Key) == "fail" {
					return nil, errors.New("boom")
				}
				return [][]_bq.Row{
					{*_bq.NewRow(map[string]any{config.CBKey: "bm-1", "name": "ok"}, _bq.OperationUpsert)},
					nil,
					{*_bq.NewRow(map[string]any{config.CBKey: "extra"}, _bq.OperationUpsert)},
				}, nil
			},
			newDcpClientFn: func(dcpCfg *dcpConfig.Dcp, _ *config.Connector, _ int, conn *connector, _ connectorOptions) (dcp.Dcp, error) {
				created = conn
				return newFakeDcp(dcpCfg), nil
			},
		})
		require.NoError(t, err)
		defer c.Close()

		require.NoError(t, created.handleBatch(nil))
		require.Error(t, created.handleBatch(&models.Batch{
			Items: []models.BatchItem{{Kind: models.BatchEventMutation, Key: []byte("fail")}},
		}))
		require.NoError(t, created.handleBatch(&models.Batch{
			Items: []models.BatchItem{
				{Kind: models.BatchEventMutation, Key: []byte("bm-1")},
				{Kind: models.BatchEventMutation, Key: []byte("bm-2")},
			},
		}))
		c.GetBulk().Drain()
		assert.Equal(t, 1, bq.inserts)
		assert.Equal(t, 1, bq.merges)
		assert.Equal(t, uint64(1), c.GetBulk().SnapshotMetrics().SkippedEventsTotal)
	})

	t.Run("finite mode panics on shutdown drain timeout", func(t *testing.T) {
		blockCh := make(chan struct{})
		bq := &fakeBQClient{
			insertFn: func(ctx context.Context) error {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-blockCh:
					return nil
				}
			},
		}

		cfg := baseCfg()
		cfg.Dcp.Dcp.Mode = dcpConfig.DcpModeFinite
		cfg.BigQuery.WriteMode = config.WriteModeAppend
		cfg.BigQuery.Bulk.ConcurrentRequest = 2

		var fd *fakeDcp
		var created *connector
		c, err := newConnector(cfg, connectorOptions{
			bqAPIVersion: _bq.V1,
			bqClient:     bq,
			newDcpClientFn: func(dcpCfg *dcpConfig.Dcp, _ *config.Connector, _ int, conn *connector, _ connectorOptions) (dcp.Dcp, error) {
				fd = newFakeDcp(dcpCfg)
				created = conn
				return fd, nil
			},
		})
		require.NoError(t, err)
		created.shutdownDrainTimeout = 30 * time.Millisecond

		fd.startFn = func() {
			_ = created.handleBatch(&models.Batch{
				Items: []models.BatchItem{
					{Kind: models.BatchEventMutation, Key: []byte("stuck"), Value: []byte(`{"name":"x"}`)},
				},
			})
			fd.Close()
		}

		assert.Panics(t, func() { c.Start() })
		close(blockCh)
	})
}

func TestBuilderImmutability(t *testing.T) {
	base := NewConnectorBuilder(config.Connector{})
	col := prometheus.NewCounter(prometheus.CounterOpts{Name: "test_bq_extra"})
	mem := storage.NewMemoryStorage()
	defer mem.Close()

	b1 := base.SetMapper(mapper.NewDefaultMapper()).
		SetBigqueryAPIVersion(_bq.V1).
		SetSinkResponseHandler(nil).
		SetBigQueryClient(&fakeBQClient{}).
		SetStorage(mem).
		SetMetadata(fakeMetadata{}).
		SetLogger(slog.Default()).
		SetMetricCollectors(col)

	b2 := base.SetBatchMapper(func(_ *models.Batch) ([][]_bq.Row, error) { return nil, nil }).
		SetMetadataFunc(func(_ dcpCouchbase.Client) md.Metadata { return fakeMetadata{} })

	assert.NotNil(t, b1.mapper)
	assert.Nil(t, b1.batchMapper)
	assert.Equal(t, mem, b1.storage)
	assert.Nil(t, b2.storage)
	assert.Nil(t, b2.mapper)
	assert.NotNil(t, b2.batchMapper)
	assert.Len(t, b1.metricCollectors, 1)
	assert.Empty(t, b2.metricCollectors)
}

type storageAwareFakeDcp struct {
	*fakeDcp
	store storage.Storage
}

func (f *storageAwareFakeDcp) GetStorage() storage.Storage {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.store
}

func (f *storageAwareFakeDcp) SetStorage(s storage.Storage) bool {
	f.mu.Lock()
	f.store = s
	f.mu.Unlock()
	return true
}

func (f *storageAwareFakeDcp) Close() {
	f.fakeDcp.Close()
	f.mu.Lock()
	st := f.store
	f.mu.Unlock()
	if closer, ok := st.(storage.Closer); ok {
		closer.Close()
	}
}

func TestConnectorSetStorageWiresMergeCoordinationAndPreservesCallerOwnership(t *testing.T) {
	mem := storage.NewMemoryStorage()
	defer mem.Close()

	cfg := config.Connector{
		Dcp: dcpConfig.Dcp{BucketName: "test-bucket"},
		BigQuery: config.BigQuery{
			ProjectId: "proj",
			DatasetId: "ds",
			TableId:   "tbl",
			WriteMode: config.WriteModeMerge,
			Bulk: config.BulkConfiguration{
				QueryExecuteThresholdCount: 1,
				QueryExecuteTickerDuration: 5 * time.Second,
			},
		},
	}

	var (
		created *connector
		fd      *storageAwareFakeDcp
	)
	c, err := newConnector(cfg, connectorOptions{
		bqAPIVersion: _bq.V1,
		bqClient:     &fakeBQClient{},
		storage:      mem,
		newDcpClientFn: func(dcpCfg *dcpConfig.Dcp, _ *config.Connector, _ int, conn *connector, _ connectorOptions) (dcp.Dcp, error) {
			created = conn
			fd = &storageAwareFakeDcp{fakeDcp: newFakeDcp(dcpCfg)}
			return fd, nil
		},
	})
	require.NoError(t, err)

	// Wrapped storage preserves MetricProvider without implementing storage.Closer.
	_, hasMetrics := fd.GetStorage().(storage.MetricProvider)
	assert.True(t, hasMetrics)
	_, isCloser := fd.GetStorage().(storage.Closer)
	assert.False(t, isCloser, "caller-owned storage must not be closed by dcp.Close()")

	require.NoError(t, created.handleBatch(&models.Batch{
		Items: []models.BatchItem{
			{Kind: models.BatchEventMutation, Key: []byte("doc-1"), Value: []byte(`{"name":"alice"}`)},
		},
	}))

	st, ok := c.GetBulk().LastMergeState()
	require.True(t, ok, "expected MergeState recorded in injected MemoryStorage")
	assert.Equal(t, uint64(1), st.Revision)
	assert.Equal(t, "tbl", st.TableId)
	assert.NotEmpty(t, st.LastMergedBy)
	assert.False(t, st.LastMergeAt.IsZero())

	// Closing Connector must NOT close caller-owned shared MemoryStorage.
	c.Close()
	_, err = mem.Set(context.Background(), "still_alive", []byte("ok"))
	require.NoError(t, err, "caller-owned MemoryStorage must remain open after Connector.Close()")

	// Also verify default dcp.GetStorage fallback path when opts.storage == nil.
	c2, err := newConnector(cfg, connectorOptions{
		bqAPIVersion: _bq.V1,
		bqClient:     &fakeBQClient{},
		newDcpClientFn: func(dcpCfg *dcpConfig.Dcp, _ *config.Connector, _ int, conn *connector, _ connectorOptions) (dcp.Dcp, error) {
			created = conn
			return &storageAwareFakeDcp{fakeDcp: newFakeDcp(dcpCfg), store: wrapCallerOwnedStorage(mem)}, nil
		},
	})
	require.NoError(t, err)
	defer c2.Close()

	require.NoError(t, created.handleBatch(&models.Batch{
		Items: []models.BatchItem{
			{Kind: models.BatchEventMutation, Key: []byte("doc-2"), Value: []byte(`{"name":"bob"}`)},
		},
	}))
	st2, ok2 := c2.GetBulk().LastMergeState()
	require.True(t, ok2)
	assert.Equal(t, uint64(2), st2.Revision)
}
