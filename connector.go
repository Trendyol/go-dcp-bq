package dcpbq

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Trendyol/go-dcp"
	_bq "github.com/Trendyol/go-dcp-bq/bigquery"
	"github.com/Trendyol/go-dcp-bq/bigquery/v1/bulk"
	"github.com/Trendyol/go-dcp-bq/bigquery/v1/client"
	"github.com/Trendyol/go-dcp-bq/config"
	"github.com/Trendyol/go-dcp-bq/couchbase"
	"github.com/Trendyol/go-dcp-bq/mapper"
	"github.com/Trendyol/go-dcp-bq/metric"
	dcpConfig "github.com/Trendyol/go-dcp/config"
	dcpCouchbase "github.com/Trendyol/go-dcp/couchbase"
	"github.com/Trendyol/go-dcp/logger"
	md "github.com/Trendyol/go-dcp/metadata"
	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/storage"
	"github.com/prometheus/client_golang/prometheus"
	"gopkg.in/yaml.v3"
)

const defaultConnectorShutdownDrainTimeout = 15 * time.Second

var envPlaceholderPattern = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)

// BatchMapper maps a full go-dcp micro-batch in one call, returning one row slice per batch item.
type BatchMapper func(batch *models.Batch) ([][]_bq.Row, error)

// Connector controls the lifecycle of a Couchbase DCP-to-BigQuery connector.
type Connector interface {
	Start()
	Close()
	GetDcpClient() dcpCouchbase.Client
	GetBulk() *bulk.Bulk
	GetBigQueryClient() client.Client
}

type shutdownHookCollector struct {
	prometheus.Collector
	onClose func()
}

func (s *shutdownHookCollector) Close() {
	if s != nil && s.onClose != nil {
		s.onClose()
	}
}

type connector struct {
	dcp                  dcp.Dcp
	bulk                 *bulk.Bulk
	mapper               mapper.Service
	batchMapper          BatchMapper
	config               *config.Connector
	stateMu              sync.Mutex
	shutdownDrainTimeout time.Duration
	drainTimerMu         sync.Mutex
	drainTimer           *time.Timer
	drainTimerOnce       sync.Once
	drainTimerStopped    bool
	closeOnce            sync.Once
	shuttingDown         atomic.Bool
	explicitClose        atomic.Bool
	drainTimedOut        atomic.Bool
	started              bool
	closing              bool
}

func (c *connector) isFiniteMode() bool {
	return c != nil && c.config != nil && c.config.Dcp.Dcp.Mode == dcpConfig.DcpModeFinite
}

func (c *connector) Start() {
	if c == nil || c.dcp == nil {
		return
	}
	c.stateMu.Lock()
	if c.started || c.closing {
		c.stateMu.Unlock()
		return
	}
	c.started = true
	c.stateMu.Unlock()

	if c.bulk != nil {
		c.bulk.StartBulk()
	}

	startReturned := false
	defer func() {
		c.markClosing()
		var fatal any
		if c.bulk != nil {
			c.bulk.MarkShuttingDown()
			_ = c.bulk.Close()
			fatal = c.bulk.TakeFatalErr()
		}
		c.stopShutdownDrainTimer()
		if startReturned && fatal != nil {
			panic(fatal)
		}
		if startReturned && c.isFiniteMode() && !c.explicitClose.Load() && c.drainTimedOut.Load() {
			panic(errors.New("finite mode shutdown drain timed out before final BigQuery writes completed"))
		}
	}()
	c.dcp.Start()
	startReturned = true
}

func (c *connector) armShutdownDrainTimer() {
	c.drainTimerOnce.Do(func() {
		drainTimeout := c.shutdownDrainTimeout
		if drainTimeout <= 0 {
			drainTimeout = defaultConnectorShutdownDrainTimeout
		}
		if c.isFiniteMode() && !c.explicitClose.Load() &&
			(c.shutdownDrainTimeout <= 0 || c.shutdownDrainTimeout == defaultConnectorShutdownDrainTimeout) &&
			c.config.BigQuery.RequestTimeout > 0 {
			drainTimeout = max(drainTimeout, c.config.BigQuery.RequestTimeout+5*time.Second)
		}
		timer := time.AfterFunc(drainTimeout, func() {
			c.drainTimedOut.Store(true)
			if c.bulk != nil {
				c.bulk.Cancel()
			}
		})
		c.drainTimerMu.Lock()
		stopped := c.drainTimerStopped
		if !stopped {
			c.drainTimer = timer
		}
		c.drainTimerMu.Unlock()
		if stopped {
			timer.Stop()
		}
	})
}

func (c *connector) stopShutdownDrainTimer() {
	c.drainTimerMu.Lock()
	c.drainTimerStopped = true
	timer := c.drainTimer
	c.drainTimer = nil
	c.drainTimerMu.Unlock()
	if timer != nil {
		timer.Stop()
	}
}

func (c *connector) markClosing() {
	c.stateMu.Lock()
	c.closing = true
	c.stateMu.Unlock()
}

func (c *connector) beginShutdown() {
	c.shuttingDown.Store(true)
	c.markClosing()
	if c.bulk != nil {
		c.bulk.MarkShuttingDown()
	}
	c.armShutdownDrainTimer()
}

func (c *connector) Close() {
	if c == nil {
		return
	}
	c.closeOnce.Do(func() {
		c.explicitClose.Store(true)
		if c.bulk != nil {
			c.bulk.MarkExplicitClose()
		}
		c.beginShutdown()
		defer c.stopShutdownDrainTimer()

		if c.dcp != nil {
			c.dcp.Close()
		}
		if c.bulk != nil {
			_ = c.bulk.Close()
		}
	})
}

func (c *connector) GetDcpClient() dcpCouchbase.Client {
	if c == nil || c.dcp == nil {
		return nil
	}
	return c.dcp.GetClient()
}

func (c *connector) GetBulk() *bulk.Bulk {
	if c == nil {
		return nil
	}
	return c.bulk
}

func (c *connector) GetBigQueryClient() client.Client {
	if c == nil || c.bulk == nil {
		return nil
	}
	return c.bulk.GetClient()
}

func batchItemToEvent(item *models.BatchItem) (couchbase.Event, bool) {
	params := couchbase.EventParams{
		ScopeName:      item.ScopeName,
		CollectionName: item.CollectionName,
		EventTime:      item.EventTime,
		Key:            item.Key,
		Value:          item.Value,
		Cas:            item.Cas,
		SeqNo:          item.Offset.SeqNo,
		RevNo:          item.RevNo,
		VbUuid:         item.Offset.VbUUID,
		VbID:           item.VbID,
	}
	switch item.Kind {
	case models.BatchEventMutation:
		return couchbase.NewMutateEventWithParams(params), true
	case models.BatchEventExpiration:
		return couchbase.NewExpireEventWithParams(params), true
	case models.BatchEventDeletion:
		return couchbase.NewDeleteEventWithParams(params), true
	default:
		return couchbase.Event{}, false
	}
}

func makeRowInsertID(item *models.BatchItem, idx int) string {
	return fmt.Sprintf("%s:%d:%d:%d", string(item.Key), item.VbID, item.Offset.SeqNo, idx)
}

func (c *connector) mapItemRows(item *models.BatchItem) ([]_bq.Row, error) {
	ev, ok := batchItemToEvent(item)
	if !ok {
		return nil, nil
	}

	key := string(item.Key)
	if ev.IsDeleted || ev.IsExpired {
		row := *_bq.NewRow(map[string]any{config.CBKey: key}, _bq.OperationDelete)
		row.Key = key
		row.EventTime = ev.EventTime
		row.InsertID = makeRowInsertID(item, 0)
		return []_bq.Row{row}, nil
	}

	rows, err := c.mapper.TransformEvents([]couchbase.Event{ev})
	if err != nil {
		return nil, err
	}
	for i := range rows {
		if rows[i].Data == nil {
			rows[i].Data = map[string]any{}
		}
		if _, hasKey := rows[i].Data[config.CBKey]; !hasKey {
			rows[i].Data[config.CBKey] = key
		}
		if rows[i].Key == "" {
			rows[i].Key = key
		}
		if rows[i].OperationType == "" {
			rows[i].OperationType = _bq.OperationUpsert
		}
		if rows[i].EventTime.IsZero() {
			rows[i].EventTime = ev.EventTime
		}
		if rows[i].InsertID == "" {
			rows[i].InsertID = makeRowInsertID(item, i)
		}
	}
	return rows, nil
}

func (c *connector) handleBatch(batch *models.Batch) error {
	if batch == nil || len(batch.Items) == 0 || c.bulk.IsClosed() {
		return nil
	}
	origItems := batch.Items
	var skipped uint64

	if c.batchMapper != nil {
		view := &models.Batch{
			Items: slices.Clone(origItems),
			Bytes: batch.Bytes,
		}
		mapStart := time.Now()
		mapped, err := c.batchMapper(view)
		c.bulk.RecordMapperDuration(time.Since(mapStart))
		if err != nil {
			logger.Log.Error("batch mapper failed", "error", err)
			return err
		}
		if len(mapped) > len(origItems) {
			logger.Log.Warn(
				"batch mapper returned more entries than batch items; ignoring trailing entries",
				"mapped", len(mapped),
				"items", len(origItems),
			)
		}
		c.bulk.ProcessBatch(
			len(origItems),
			func(i int) (time.Time, []_bq.Row) {
				item := &origItems[i]
				if i >= len(mapped) || len(mapped[i]) == 0 {
					skipped++
					return item.EventTime, nil
				}
				rows := mapped[i]
				for j := range rows {
					if rows[j].EventTime.IsZero() {
						rows[j].EventTime = item.EventTime
					}
					if rows[j].InsertID == "" {
						rows[j].InsertID = makeRowInsertID(item, j)
					}
				}
				return item.EventTime, rows
			},
			batch.Ack,
			batch.Commit,
		)
		c.bulk.RecordSkippedEvents(skipped)
		return nil
	}

	mappedRows := make([][]_bq.Row, len(origItems))
	mapStart := time.Now()
	for i := range origItems {
		rows, err := c.mapItemRows(&origItems[i])
		if err != nil {
			c.bulk.RecordMapperDuration(time.Since(mapStart))
			logger.Log.Error("cannot map event", "key", string(origItems[i].Key), "error", err)
			return err
		}
		if len(rows) == 0 {
			skipped++
		}
		mappedRows[i] = rows
	}
	c.bulk.RecordMapperDuration(time.Since(mapStart))
	c.bulk.RecordSkippedEvents(skipped)

	c.bulk.ProcessBatch(
		len(origItems),
		func(i int) (time.Time, []_bq.Row) {
			return origItems[i].EventTime, mappedRows[i]
		},
		batch.Ack,
		batch.Commit,
	)
	return nil
}

func isYAMLNullLiteral(s string) bool {
	switch s {
	case "", "~", "null", "Null", "NULL":
		return true
	default:
		return false
	}
}

func expandYAMLEnvNodes(node *yaml.Node) {
	if node == nil {
		return
	}
	if node.Kind == yaml.ScalarNode && (node.Tag == "!!str" || node.Tag == "") && strings.Contains(node.Value, "${") {
		replaced := false
		out := envPlaceholderPattern.ReplaceAllStringFunc(node.Value, func(match string) string {
			name := match[2 : len(match)-1]
			val, ok := os.LookupEnv(name)
			if !ok {
				return match
			}
			replaced = true
			return val
		})
		if replaced {
			node.Value = out
			if node.Style == 0 && !isYAMLNullLiteral(out) {
				node.Tag = ""
			} else if node.Style != 0 {
				node.Tag = "!!str"
			}
		}
	}
	for _, child := range node.Content {
		expandYAMLEnvNodes(child)
	}
}

func newConnectorConfigFromPath(path string) (*config.Connector, error) {
	file, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read config file: %w", err)
	}
	var doc yaml.Node
	if err := yaml.Unmarshal(file, &doc); err != nil {
		return nil, fmt.Errorf("failed to parse config file: %w", err)
	}
	expandYAMLEnvNodes(&doc)
	var c config.Connector
	if doc.Kind != 0 {
		if err := doc.Decode(&c); err != nil {
			return nil, fmt.Errorf("failed to decode config file: %w", err)
		}
	}
	return &c, nil
}

func newConfig(cf any) (*config.Connector, error) {
	switch v := cf.(type) {
	case *config.Connector:
		if v == nil {
			return nil, errors.New("config cannot be nil")
		}
		return v.Clone(), nil
	case config.Connector:
		return v.Clone(), nil
	case string:
		return newConnectorConfigFromPath(v)
	default:
		return nil, errors.New("invalid config")
	}
}

type connectorOptions struct {
	mapper              mapper.Service
	batchMapper         BatchMapper
	bqAPIVersion        _bq.APIVersion
	sinkResponseHandler bulk.SinkResponseHandler
	bqClient            client.Client
	storage             storage.Storage
	md                  md.Metadata
	mdFunc              func(client dcpCouchbase.Client) md.Metadata
	customLogger        *slog.Logger
	metricCollectors    []prometheus.Collector
	mapperSet           bool
	loggerSet           bool
	newDcpClientFn      func(*dcpConfig.Dcp, *config.Connector, int, *connector, connectorOptions) (dcp.Dcp, error)
}

func newDcpClient(
	dcpCfg *dcpConfig.Dcp,
	cfg *config.Connector,
	byteSizeLimit int,
	conn *connector,
	opts connectorOptions,
) (dcp.Dcp, error) {
	batchCfg := models.BatchConfig{
		MaxEvents:     cfg.BigQuery.Bulk.MaxBufferSize,
		MaxBytes:      byteSizeLimit,
		FlushInterval: cfg.BigQuery.Bulk.BufferFlushTickerDuration,
		AutoAck:       false,
	}
	if opts.loggerSet {
		return dcp.NewBatchDcpWithLogger(dcpCfg, batchCfg, conn.handleBatch, opts.customLogger)
	}
	return dcp.NewBatchDcp(dcpCfg, batchCfg, conn.handleBatch)
}

func isBuiltinDcpMetadataType(metadataType string) bool {
	switch metadataType {
	case "", dcpConfig.MetadataTypeCouchbase, dcpConfig.MetadataTypeFile, dcpConfig.MetadataTypeNoop:
		return true
	default:
		return false
	}
}

func prepareConnectorConfig(cf any, opts connectorOptions) (*config.Connector, int, error) {
	if opts.bqAPIVersion != _bq.V1 {
		return nil, 0, fmt.Errorf("unsupported bigquery api version: %d", opts.bqAPIVersion)
	}
	cfg, err := newConfig(cf)
	if err != nil {
		return nil, 0, err
	}
	if opts.mapperSet && opts.mapper == nil && opts.batchMapper == nil {
		return nil, 0, errors.New("mapper cannot be nil")
	}
	cpType, err := config.NormalizeCheckpointType(cfg.Dcp.Checkpoint.Type)
	if err != nil {
		return nil, 0, err
	}
	cfg.ApplyDefaults()
	cfg.Dcp.Checkpoint.Type = cpType

	if opts.bqClient == nil {
		if err := cfg.Validate(); err != nil {
			return nil, 0, err
		}
	} else if err := cfg.BigQuery.ValidateRuntime(); err != nil {
		return nil, 0, err
	}

	byteSizeLimit, err := cfg.BigQuery.Bulk.ParseByteSizeLimit()
	if err != nil {
		return nil, 0, err
	}
	return cfg, byteSizeLimit, nil
}

type nonClosingStorage struct {
	storage.Storage
}

type nonClosingMetricStorage struct {
	storage.Storage
	mp storage.MetricProvider
}

func (n nonClosingMetricStorage) SnapshotMetrics() storage.MetricsSnapshot {
	return n.mp.SnapshotMetrics()
}

// wrapCallerOwnedStorage omits storage.Closer so dcp.Close() does not close caller-owned
// shared storage (e.g. a shared MemoryStorage in multi-pod tests) while preserving metrics.
func wrapCallerOwnedStorage(st storage.Storage) storage.Storage {
	if st == nil {
		return nil
	}
	if mp, ok := st.(storage.MetricProvider); ok {
		return nonClosingMetricStorage{Storage: st, mp: mp}
	}
	return nonClosingStorage{Storage: st}
}

func attachConnectorMetadata(dcpClient dcp.Dcp, opts connectorOptions) error {
	switch {
	case opts.md != nil:
		dcpClient.SetMetadata(opts.md)
	case opts.mdFunc != nil:
		custom := opts.mdFunc(dcpClient.GetClient())
		if custom == nil {
			return errors.New("metadata func returned nil")
		}
		dcpClient.SetMetadata(custom)
	}
	return nil
}

func newConnector(cf any, opts connectorOptions) (Connector, error) {
	cfg, byteSizeLimit, err := prepareConnectorConfig(cf, opts)
	if err != nil {
		return nil, err
	}

	metadataType := strings.TrimSpace(cfg.Dcp.Metadata.Type)
	if opts.md == nil && opts.mdFunc == nil && !isBuiltinDcpMetadataType(metadataType) {
		return nil, errors.New("unsupported metadata type: " + metadataType)
	}

	if opts.loggerSet {
		logger.Set(opts.customLogger)
	}
	printConfiguration(cfg.BigQuery)

	conn := &connector{
		config:               cfg,
		mapper:               opts.mapper,
		batchMapper:          opts.batchMapper,
		shutdownDrainTimeout: defaultConnectorShutdownDrainTimeout,
	}
	if conn.mapper == nil && conn.batchMapper == nil {
		conn.mapper = mapper.NewDefaultMapper()
	}

	dcpCfg := cfg.Dcp
	if opts.md != nil || opts.mdFunc != nil {
		dcpCfg.Metadata.Type = dcpConfig.MetadataTypeNoop
	}

	dcpFactory := opts.newDcpClientFn
	if dcpFactory == nil {
		dcpFactory = newDcpClient
	}
	dcpClient, err := dcpFactory(&dcpCfg, cfg, byteSizeLimit, conn, opts)
	if err != nil {
		logger.Log.Error("Dcp error", "error", config.SanitizeCredentialsInText(err.Error()))
		return nil, err
	}
	conn.dcp = dcpClient

	cleanupDcp := func() {
		if dcpClient != nil {
			dcpClient.Close()
		}
	}

	if err := attachConnectorMetadata(dcpClient, opts); err != nil {
		cleanupDcp()
		return nil, err
	}

	connStorage := opts.storage
	if connStorage != nil {
		dcp.SetStorage(dcpClient, wrapCallerOwnedStorage(connStorage))
	} else {
		connStorage = dcp.GetStorage(dcpClient)
	}

	bulkProcessor, err := bulk.NewWithOptions(cfg, func() { dcpClient.Commit() }, bulk.Options{
		Client:              opts.bqClient,
		SinkResponseHandler: opts.sinkResponseHandler,
		Storage:             connStorage,
	})
	if err != nil {
		cleanupDcp()
		return nil, err
	}
	conn.bulk = bulkProcessor

	dcpClient.SetEventHandler(&DcpEventHandler{
		isFinite: cfg.Dcp.IsDcpModeFinite(),
		bulk:     bulkProcessor,
	})

	collector := metric.NewMetricCollector(bulkProcessor)
	hookedCollector := &shutdownHookCollector{
		Collector: collector,
		onClose: func() {
			conn.beginShutdown()
		},
	}
	collectors := make([]prometheus.Collector, 0, 1+len(opts.metricCollectors))
	collectors = append(collectors, hookedCollector)
	collectors = append(collectors, opts.metricCollectors...)
	dcpClient.SetMetricCollectors(collectors...)

	return conn, nil
}

func printConfiguration(cfg config.BigQuery) {
	b, err := json.Marshal(cfg)
	if err != nil {
		logger.Log.Error("error while marshaling bigquery configuration", "error", err)
		return
	}
	logger.Log.Info("using bigquery config", "config", string(b))
}

// ConnectorBuilder configures and builds a Couchbase DCP-to-BigQuery Connector.
type ConnectorBuilder struct {
	config              any
	mapper              mapper.Service
	batchMapper         BatchMapper
	bqAPIVersion        _bq.APIVersion
	sinkResponseHandler bulk.SinkResponseHandler
	bqClient            client.Client
	storage             storage.Storage
	md                  md.Metadata
	mdFunc              func(client dcpCouchbase.Client) md.Metadata
	customLogger        *slog.Logger
	metricCollectors    []prometheus.Collector
	mapperSet           bool
	loggerSet           bool
}

func NewConnectorBuilder(cf any) ConnectorBuilder {
	return ConnectorBuilder{
		config:       cf,
		mapper:       mapper.NewDefaultMapper(),
		bqAPIVersion: _bq.V1,
	}
}

func (c ConnectorBuilder) SetMapper(m mapper.Service) ConnectorBuilder {
	c.mapper = m
	c.batchMapper = nil
	c.mapperSet = true
	return c
}

func (c ConnectorBuilder) SetBatchMapper(bm BatchMapper) ConnectorBuilder {
	c.batchMapper = bm
	c.mapper = nil
	c.mapperSet = true
	return c
}

func (c ConnectorBuilder) SetBigqueryAPIVersion(version _bq.APIVersion) ConnectorBuilder {
	c.bqAPIVersion = version
	return c
}

func (c ConnectorBuilder) SetSinkResponseHandler(handler bulk.SinkResponseHandler) ConnectorBuilder {
	c.sinkResponseHandler = handler
	return c
}

func (c ConnectorBuilder) SetBigQueryClient(bqClient client.Client) ConnectorBuilder {
	c.bqClient = bqClient
	return c
}

// SetStorage overrides the go-dcp internal connector storage used for multi-pod MERGE
// coordination (useful with storage.NewMemoryStorage() in unit tests). Caller-owned
// storage is never closed by Connector.Close(). Passing nil uses go-dcp's default storage.
func (c ConnectorBuilder) SetStorage(st storage.Storage) ConnectorBuilder {
	c.storage = st
	return c
}

func (c ConnectorBuilder) SetMetadata(metadata md.Metadata) ConnectorBuilder {
	c.md = metadata
	c.mdFunc = nil
	return c
}

func (c ConnectorBuilder) SetMetadataFunc(fn func(client dcpCouchbase.Client) md.Metadata) ConnectorBuilder {
	c.mdFunc = fn
	c.md = nil
	return c
}

func (c ConnectorBuilder) SetLogger(l *slog.Logger) ConnectorBuilder {
	c.customLogger = l
	c.loggerSet = true
	return c
}

func (c ConnectorBuilder) SetMetricCollectors(collectors ...prometheus.Collector) ConnectorBuilder {
	c.metricCollectors = append(slices.Clone(c.metricCollectors), collectors...)
	return c
}

func (c ConnectorBuilder) Build() (Connector, error) {
	return newConnector(c.config, connectorOptions{
		mapper:              c.mapper,
		batchMapper:         c.batchMapper,
		bqAPIVersion:        c.bqAPIVersion,
		sinkResponseHandler: c.sinkResponseHandler,
		bqClient:            c.bqClient,
		storage:             c.storage,
		md:                  c.md,
		mdFunc:              c.mdFunc,
		customLogger:        c.customLogger,
		metricCollectors:    slices.Clone(c.metricCollectors),
		mapperSet:           c.mapperSet,
		loggerSet:           c.loggerSet,
	})
}
