package integration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/bigquery"
	dcpbq "github.com/Trendyol/go-dcp-bq"
	_bq "github.com/Trendyol/go-dcp-bq/bigquery"
	"github.com/Trendyol/go-dcp-bq/bigquery/v1/bulk"
	"github.com/Trendyol/go-dcp-bq/config"
	"github.com/Trendyol/go-dcp-bq/mapper"
	dcpConfig "github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/models"
	"github.com/couchbase/gocb/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"
)

const (
	defaultCBHost        = "localhost:8091"
	defaultCBUser        = "user"
	defaultCBPass        = "password"
	defaultBQEndpoint    = "http://localhost:9050"
	defaultBQProject     = "dcp-test-project"
	defaultBQDataset     = "dcp_test"
	travelSampleDocCount = 31591
)

func envOr(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func cbHost() string     { return envOr("CB_HOST", defaultCBHost) }
func cbUser() string     { return envOr("CB_USERNAME", defaultCBUser) }
func cbPass() string     { return envOr("CB_PASSWORD", defaultCBPass) }
func bqEndpoint() string { return envOr("BQ_ENDPOINT", defaultBQEndpoint) }
func bqProject() string  { return envOr("BQ_PROJECT", defaultBQProject) }
func bqDataset() string  { return envOr("BQ_DATASET", defaultBQDataset) }

func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := ln.Addr().(*net.TCPAddr).Port
	require.NoError(t, ln.Close())
	return port
}

func newBQClient(t *testing.T) *bigquery.Client {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	c, err := bigquery.NewClient(ctx, bqProject(),
		option.WithEndpoint(bqEndpoint()),
		option.WithoutAuthentication(),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func createBQTable(t *testing.T, c *bigquery.Client, tableName string, schema bigquery.Schema) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	tbl := c.Dataset(bqDataset()).Table(tableName)
	require.NoError(t, tbl.Create(ctx, &bigquery.TableMetadata{Schema: schema}))
	t.Cleanup(func() {
		dCtx, dCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer dCancel()
		_ = tbl.Delete(dCtx)
	})
}

func queryCount(t *testing.T, c *bigquery.Client, tableName string) (int64, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	q := c.Query(fmt.Sprintf("SELECT COUNT(*) FROM `%s`.`%s`.`%s`", bqProject(), bqDataset(), tableName))
	it, err := q.Read(ctx)
	if err != nil {
		return 0, err
	}
	var vals []bigquery.Value
	if err := it.Next(&vals); err != nil {
		return 0, err
	}
	if len(vals) == 0 {
		return 0, errors.New("empty count result")
	}
	switch v := vals[0].(type) {
	case int64:
		return v, nil
	default:
		return 0, fmt.Errorf("unexpected count type %T", vals[0])
	}
}

func queryRows(t *testing.T, c *bigquery.Client, sql string) ([]map[string]bigquery.Value, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	it, err := c.Query(sql).Read(ctx)
	if err != nil {
		return nil, err
	}
	var out []map[string]bigquery.Value
	for {
		var row map[string]bigquery.Value
		err := it.Next(&row)
		if errors.Is(err, iterator.Done) {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		out = append(out, row)
	}
}

func listTableNamesWithPrefix(t *testing.T, c *bigquery.Client, prefix string) []string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	it := c.Dataset(bqDataset()).Tables(ctx)
	var names []string
	for {
		tbl, err := it.Next()
		if errors.Is(err, iterator.Done) {
			break
		}
		require.NoError(t, err)
		if strings.HasPrefix(tbl.TableID, prefix) {
			names = append(names, tbl.TableID)
		}
	}
	return names
}

func newCouchbaseCluster(t *testing.T) *gocb.Cluster {
	t.Helper()
	host := strings.TrimPrefix(strings.TrimPrefix(cbHost(), "http://"), "https://")
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	cluster, err := gocb.Connect("couchbase://"+host, gocb.ClusterOptions{
		Authenticator: gocb.PasswordAuthenticator{
			Username: cbUser(),
			Password: cbPass(),
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = cluster.Close(nil) })
	return cluster
}

func flushBucket(t *testing.T, bucket string) {
	t.Helper()
	url := fmt.Sprintf("http://%s/pools/default/buckets/%s/controller/doFlush",
		strings.TrimPrefix(strings.TrimPrefix(cbHost(), "http://"), "https://"), bucket)
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, url, nil)
	require.NoError(t, err)
	req.SetBasicAuth(cbUser(), cbPass())
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	_, _ = io.Copy(io.Discard, resp.Body)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, http.StatusOK, resp.StatusCode)
	time.Sleep(1500 * time.Millisecond)
}

func baseConnectorConfig(t *testing.T, bucket, tableName, groupName string) config.Connector {
	t.Helper()
	return config.Connector{
		Dcp: dcpConfig.Dcp{
			Hosts:      []string{cbHost()},
			Username:   cbUser(),
			Password:   cbPass(),
			BucketName: bucket,
			RollbackMitigation: dcpConfig.RollbackMitigation{
				Disabled: true,
			},
			API: dcpConfig.API{
				Disabled: true,
			},
			Metric: dcpConfig.Metric{
				Path: "/metrics",
			},
			Dcp: dcpConfig.ExternalDcp{
				Group: dcpConfig.DCPGroup{
					Name: groupName,
					Membership: dcpConfig.DCPGroupMembership{
						Type: "static",
					},
				},
			},
			Metadata: dcpConfig.Metadata{
				Type: dcpConfig.MetadataTypeNoop,
			},
		},
		BigQuery: config.BigQuery{
			ProjectId:             bqProject(),
			DatasetId:             bqDataset(),
			TableId:               tableName,
			Endpoint:              bqEndpoint(),
			WithoutAuthentication: true,
			WriteMode:             config.WriteModeMerge,
			Bulk: config.BulkConfiguration{
				MaxBufferSize:              1000,
				ByteSizeLimit:              "10mb",
				MaxBatchSize:               500,
				MaxConcurrentInserts:       4,
				ConcurrentRequest:          1,
				BufferFlushTickerDuration:  200 * time.Millisecond,
				QueryExecuteTickerDuration: 500 * time.Millisecond,
				QueryExecuteThresholdCount: 10000,
			},
		},
	}
}

func startConnectorAsync(t *testing.T, conn dcpbq.Connector) func() {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		conn.Start()
	}()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			conn.Close()
			select {
			case <-done:
			case <-time.After(25 * time.Second):
				t.Errorf("connector Start did not exit within 25s after Close")
			}
		})
	}
	t.Cleanup(stop)
	return stop
}

func TestTravelSampleBackfillAndMetrics(t *testing.T) {
	bq := newBQClient(t)
	tableName := fmt.Sprintf("travel_sample_%d", time.Now().UnixNano())
	createBQTable(t, bq, tableName, bigquery.Schema{
		{Name: config.CBKey, Type: bigquery.StringFieldType},
		{Name: "type", Type: bigquery.StringFieldType},
		{Name: "name", Type: bigquery.StringFieldType},
		{Name: "country", Type: bigquery.StringFieldType},
	})

	metricPort := freePort(t)
	cfg := baseConnectorConfig(t, "dcp-test", tableName, fmt.Sprintf("grp-travel-%d", time.Now().UnixNano()))
	cfg.Dcp.API.Disabled = false
	cfg.Dcp.API.Port = metricPort
	cfg.BigQuery.WriteMode = config.WriteModeAppend
	cfg.BigQuery.Bulk.ConcurrentRequest = 4
	cfg.BigQuery.Bulk.MaxBufferSize = 2000
	cfg.BigQuery.Bulk.MaxBatchSize = 1000
	cfg.BigQuery.Bulk.MaxConcurrentInserts = 4

	m := mapper.New(&mapper.Config{
		Mappings: map[string]string{
			"type":    "type",
			"name":    "name",
			"country": "country",
		},
	})

	conn, err := dcpbq.NewConnectorBuilder(cfg).SetMapper(m).Build()
	require.NoError(t, err)
	stop := startConnectorAsync(t, conn)

	require.Eventually(t, func() bool {
		snap := conn.GetBulk().SnapshotMetrics()
		if snap.RowsInsertedSuccess < travelSampleDocCount {
			return false
		}
		n, qErr := queryCount(t, bq, tableName)
		return qErr == nil && n == travelSampleDocCount
	}, 90*time.Second, 500*time.Millisecond)

	// Verify sample document content landed accurately.
	rows, err := queryRows(t, bq, fmt.Sprintf(
		"SELECT `%s`, `type`, `name`, `country` FROM `%s`.`%s`.`%s` WHERE `%s` = 'airline_10'",
		config.CBKey, bqProject(), bqDataset(), tableName, config.CBKey,
	))
	require.NoError(t, err)
	require.Len(t, rows, 1)
	assert.Equal(t, "airline", rows[0]["type"])
	assert.Equal(t, "40-Mile Air", rows[0]["name"])
	assert.Equal(t, "United States", rows[0]["country"])

	// Scrape Prometheus metrics endpoint and confirm core connector metrics are exposed.
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet,
		fmt.Sprintf("http://127.0.0.1:%d/metrics", metricPort), nil)
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	bodyBytes, err := io.ReadAll(resp.Body)
	require.NoError(t, resp.Body.Close())
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	body := string(bodyBytes)

	for _, metricName := range []string{
		"cbgo_bigquery_connector_latency_ms_current",
		"cbgo_bigquery_connector_bulk_request_process_latency_ms_current",
		"cbgo_bigquery_connector_batch_flushes_total",
		"cbgo_bigquery_connector_batch_duration_seconds_bucket",
		"cbgo_bigquery_connector_rows_inserted_total",
		"cbgo_bigquery_connector_insert_duration_seconds_bucket",
		"cbgo_bigquery_connector_merge_queries_total",
		"cbgo_bigquery_connector_mapper_duration_seconds_bucket",
		"cbgo_bigquery_connector_staged_rows_current",
		"cbgo_bigquery_connector_in_flight_batches",
	} {
		assert.Contains(t, body, metricName)
	}

	snap := conn.GetBulk().SnapshotMetrics()
	assert.GreaterOrEqual(t, snap.RowsInsertedSuccess, uint64(travelSampleDocCount))
	assert.Equal(t, uint64(0), snap.BatchFlushesError)

	stop()
}

func TestLiveMergeHotKeyDeletesExpirationsAndBatchMapper(t *testing.T) {
	flushBucket(t, "live-test")
	bq := newBQClient(t)
	cluster := newCouchbaseCluster(t)
	bucket := cluster.Bucket("live-test")
	require.NoError(t, bucket.WaitUntilReady(15*time.Second, nil))
	cbColl := bucket.DefaultCollection()

	tableName := fmt.Sprintf("live_merge_%d", time.Now().UnixNano())
	createBQTable(t, bq, tableName, bigquery.Schema{
		{Name: config.CBKey, Type: bigquery.StringFieldType},
		{Name: "version", Type: bigquery.IntegerFieldType},
		{Name: "label", Type: bigquery.StringFieldType},
	})

	cfg := baseConnectorConfig(t, "live-test", tableName, fmt.Sprintf("grp-live-%d", time.Now().UnixNano()))
	cfg.BigQuery.Bulk.MaxBufferSize = 10
	cfg.BigQuery.Bulk.BufferFlushTickerDuration = 100 * time.Millisecond
	cfg.BigQuery.Bulk.QueryExecuteTickerDuration = 300 * time.Millisecond
	cfg.BigQuery.Bulk.QueryExecuteThresholdCount = 50

	// Use custom SetBatchMapper to verify end-to-end batch mapping for mutations, deletes, and expirations.
	batchMapper := func(batch *models.Batch) ([][]_bq.Row, error) {
		out := make([][]_bq.Row, len(batch.Items))
		for i := range batch.Items {
			item := &batch.Items[i]
			key := string(item.Key)
			insertID := fmt.Sprintf("%s:%d", key, item.Offset.SeqNo)
			switch item.Kind {
			case models.BatchEventMutation:
				var doc map[string]any
				if err := json.Unmarshal(item.Value, &doc); err != nil {
					continue
				}
				doc[config.CBKey] = key
				out[i] = []_bq.Row{{
					Key:           key,
					Data:          doc,
					OperationType: _bq.OperationUpsert,
					EventTime:     item.EventTime,
					InsertID:      insertID,
				}}
			case models.BatchEventDeletion, models.BatchEventExpiration:
				out[i] = []_bq.Row{{
					Key:           key,
					Data:          map[string]any{config.CBKey: key},
					OperationType: _bq.OperationDelete,
					EventTime:     item.EventTime,
					InsertID:      insertID,
				}}
			}
		}
		return out, nil
	}

	conn, err := dcpbq.NewConnectorBuilder(cfg).SetBatchMapper(batchMapper).Build()
	require.NoError(t, err)
	stop := startConnectorAsync(t, conn)

	// Rapidly update hot-key-1 twenty times to stress intra-batch coalescing + cross-batch conflict MERGE.
	for v := 1; v <= 20; v++ {
		_, err := cbColl.Upsert("hot-key-1", map[string]any{"version": v, "label": fmt.Sprintf("rev-%d", v)}, nil)
		require.NoError(t, err)
	}
	_, err = cbColl.Upsert("delete-me", map[string]any{"version": 1, "label": "doomed"}, nil)
	require.NoError(t, err)
	_, err = cbColl.Upsert("expire-me", map[string]any{"version": 1, "label": "ephemeral"}, &gocb.UpsertOptions{
		Expiry: 2 * time.Second,
	})
	require.NoError(t, err)

	// Wait until all 3 keys land and hot-key-1 reaches version 20.
	require.Eventually(t, func() bool {
		rows, qErr := queryRows(t, bq, fmt.Sprintf(
			"SELECT `%s`, `version`, `label` FROM `%s`.`%s`.`%s`",
			config.CBKey, bqProject(), bqDataset(), tableName,
		))
		if qErr != nil || len(rows) != 3 {
			return false
		}
		for _, r := range rows {
			if r[config.CBKey] == "hot-key-1" {
				return r["version"] == int64(20) && r["label"] == "rev-20"
			}
		}
		return false
	}, 30*time.Second, 250*time.Millisecond)

	// Delete one key and trigger lazy TTL expiration on the other.
	_, err = cbColl.Remove("delete-me", nil)
	require.NoError(t, err)
	time.Sleep(2500 * time.Millisecond)
	_, _ = cbColl.Get("expire-me", nil)

	require.Eventually(t, func() bool {
		_, _ = cbColl.Get("expire-me", nil)
		rows, qErr := queryRows(t, bq, fmt.Sprintf(
			"SELECT `%s`, `version`, `label` FROM `%s`.`%s`.`%s`",
			config.CBKey, bqProject(), bqDataset(), tableName,
		))
		return qErr == nil && len(rows) == 1 && rows[0][config.CBKey] == "hot-key-1" && rows[0]["version"] == int64(20)
	}, 30*time.Second, 250*time.Millisecond)

	snap := conn.GetBulk().SnapshotMetrics()
	assert.GreaterOrEqual(t, snap.MergeQueriesSuccess, uint64(1))
	assert.Equal(t, uint64(0), snap.MergeQueriesError)

	stop()

	// Verify temporary staging tables were cleaned up after MERGE / Close.
	assert.Empty(t, listTableNamesWithPrefix(t, bq, tableName+"_tmp_"))
}

type e2eSinkHandler struct {
	mu        sync.Mutex
	successes int
	errors    []*bulk.SinkResponseContext
}

func (h *e2eSinkHandler) OnSuccess(_ *bulk.SinkResponseContext) {
	h.mu.Lock()
	h.successes++
	h.mu.Unlock()
}

func (h *e2eSinkHandler) OnError(ctx *bulk.SinkResponseContext) {
	h.mu.Lock()
	h.errors = append(h.errors, ctx)
	h.mu.Unlock()
}

func TestAppendModePipelinedStreamingAndSinkResponseHandler(t *testing.T) {
	flushBucket(t, "live-test")
	bq := newBQClient(t)
	cluster := newCouchbaseCluster(t)
	bucket := cluster.Bucket("live-test")
	require.NoError(t, bucket.WaitUntilReady(15*time.Second, nil))
	cbColl := bucket.DefaultCollection()

	tableName := fmt.Sprintf("append_stream_%d", time.Now().UnixNano())
	createBQTable(t, bq, tableName, bigquery.Schema{
		{Name: config.CBKey, Type: bigquery.StringFieldType},
		{Name: "seq", Type: bigquery.IntegerFieldType},
		{Name: config.EventTime, Type: bigquery.TimestampFieldType},
		{Name: config.OperationType, Type: bigquery.StringFieldType},
	})

	const totalDocs = 100
	for i := range totalDocs {
		_, err := cbColl.Upsert(fmt.Sprintf("app-%d", i), map[string]any{"seq": i}, nil)
		require.NoError(t, err)
	}

	handler := &e2eSinkHandler{}
	cfg := baseConnectorConfig(t, "live-test", tableName, fmt.Sprintf("grp-append-%d", time.Now().UnixNano()))
	cfg.BigQuery.WriteMode = config.WriteModeAppend
	cfg.BigQuery.Bulk.ConcurrentRequest = 4
	cfg.BigQuery.Bulk.MaxBufferSize = 25
	cfg.BigQuery.Bulk.BufferFlushTickerDuration = 100 * time.Millisecond

	conn, err := dcpbq.NewConnectorBuilder(cfg).
		SetSinkResponseHandler(handler).
		Build()
	require.NoError(t, err)
	stop := startConnectorAsync(t, conn)

	require.Eventually(t, func() bool {
		n, qErr := queryCount(t, bq, tableName)
		return qErr == nil && n == totalDocs
	}, 30*time.Second, 200*time.Millisecond)

	// Append a deletion event and confirm it lands as a DELETE audit row in append mode.
	_, err = cbColl.Remove("app-0", nil)
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		rows, qErr := queryRows(t, bq, fmt.Sprintf(
			"SELECT `%s`, `%s` FROM `%s`.`%s`.`%s` WHERE `%s` = 'app-0' AND `%s` = 'DELETE'",
			config.CBKey, config.OperationType, bqProject(), bqDataset(), tableName, config.CBKey, config.OperationType,
		))
		return qErr == nil && len(rows) == 1
	}, 20*time.Second, 200*time.Millisecond)

	handler.mu.Lock()
	assert.GreaterOrEqual(t, handler.successes, totalDocs+1)
	assert.Empty(t, handler.errors)
	handler.mu.Unlock()

	snap := conn.GetBulk().SnapshotMetrics()
	assert.Equal(t, uint64(0), snap.MergeQueriesSuccess, "append mode must not run MERGE queries")
	assert.GreaterOrEqual(t, snap.RowsInsertedSuccess, uint64(totalDocs+1))

	stop()
	assert.Empty(t, listTableNamesWithPrefix(t, bq, tableName+"_tmp_"))
}

func TestFiniteModeAndManualCheckpointResume(t *testing.T) {
	flushBucket(t, "live-test")
	flushBucket(t, "checkpoint-bucket-name")

	bq := newBQClient(t)
	cluster := newCouchbaseCluster(t)
	bucket := cluster.Bucket("live-test")
	require.NoError(t, bucket.WaitUntilReady(15*time.Second, nil))
	cbColl := bucket.DefaultCollection()

	tableName := fmt.Sprintf("finite_resume_%d", time.Now().UnixNano())
	createBQTable(t, bq, tableName, bigquery.Schema{
		{Name: config.CBKey, Type: bigquery.StringFieldType},
		{Name: "phase", Type: bigquery.IntegerFieldType},
		{Name: "n", Type: bigquery.IntegerFieldType},
	})

	for i := range 20 {
		_, err := cbColl.Upsert(fmt.Sprintf("phase1-%d", i), map[string]any{"phase": 1, "n": i}, nil)
		require.NoError(t, err)
	}

	groupName := fmt.Sprintf("grp-finite-%d", time.Now().UnixNano())
	buildFiniteCfg := func() config.Connector {
		cfg := baseConnectorConfig(t, "live-test", tableName, groupName)
		cfg.Dcp.Dcp.Mode = dcpConfig.DcpModeFinite
		cfg.Dcp.Checkpoint.Type = "manual"
		cfg.Dcp.Metadata = dcpConfig.Metadata{
			Type: dcpConfig.MetadataTypeCouchbase,
			Config: map[string]string{
				"bucket":     "checkpoint-bucket-name",
				"scope":      "_default",
				"collection": "_default",
			},
		}
		cfg.BigQuery.Bulk.BufferFlushTickerDuration = 100 * time.Millisecond
		cfg.BigQuery.Bulk.QueryExecuteTickerDuration = 200 * time.Millisecond
		return cfg
	}

	// Phase 1: finite connector streams all 20 docs, merges, commits manual checkpoints, and exits on its own.
	conn1, err := dcpbq.NewConnectorBuilder(buildFiniteCfg()).Build()
	require.NoError(t, err)
	done1 := make(chan struct{})
	go func() {
		defer close(done1)
		conn1.Start()
	}()
	select {
	case <-done1:
	case <-time.After(45 * time.Second):
		conn1.Close()
		t.Fatal("finite phase 1 did not exit cleanly within 45s")
	}

	n, err := queryCount(t, bq, tableName)
	require.NoError(t, err)
	assert.Equal(t, int64(20), n)

	// Phase 2: insert 10 new docs and verify resumed connector processes ONLY the 10 new docs.
	for i := range 10 {
		_, err := cbColl.Upsert(fmt.Sprintf("phase2-%d", i), map[string]any{"phase": 2, "n": i}, nil)
		require.NoError(t, err)
	}

	var phase2Keys sync.Map
	var phase2Count atomic.Int32
	trackingMapper := func(batch *models.Batch) ([][]_bq.Row, error) {
		out := make([][]_bq.Row, len(batch.Items))
		for i := range batch.Items {
			item := &batch.Items[i]
			if item.Kind != models.BatchEventMutation {
				continue
			}
			key := string(item.Key)
			phase2Keys.Store(key, true)
			phase2Count.Add(1)
			var doc map[string]any
			if uErr := json.Unmarshal(item.Value, &doc); uErr != nil {
				continue
			}
			doc[config.CBKey] = key
			out[i] = []_bq.Row{{
				Key:           key,
				Data:          doc,
				OperationType: _bq.OperationUpsert,
				EventTime:     item.EventTime,
				InsertID:      fmt.Sprintf("%s:%d", key, item.Offset.SeqNo),
			}}
		}
		return out, nil
	}

	conn2, err := dcpbq.NewConnectorBuilder(buildFiniteCfg()).SetBatchMapper(trackingMapper).Build()
	require.NoError(t, err)
	done2 := make(chan struct{})
	go func() {
		defer close(done2)
		conn2.Start()
	}()
	select {
	case <-done2:
	case <-time.After(45 * time.Second):
		conn2.Close()
		t.Fatal("finite phase 2 did not exit cleanly within 45s")
	}

	n, err = queryCount(t, bq, tableName)
	require.NoError(t, err)
	assert.Equal(t, int64(30), n)
	assert.Equal(t, int32(10), phase2Count.Load(), "resumed connector should only process the 10 new phase 2 documents")
	for i := range 20 {
		_, reprocessed := phase2Keys.Load(fmt.Sprintf("phase1-%d", i))
		assert.False(t, reprocessed, "phase 1 doc phase1-%d should not be reprocessed after checkpoint commit", i)
	}
}

func TestCouchbaseMembershipRebalance(t *testing.T) {
	flushBucket(t, "live-test")
	flushBucket(t, "checkpoint-bucket-name")

	bq := newBQClient(t)
	cluster := newCouchbaseCluster(t)
	bucket := cluster.Bucket("live-test")
	require.NoError(t, bucket.WaitUntilReady(15*time.Second, nil))
	cbColl := bucket.DefaultCollection()

	tableName := fmt.Sprintf("rebalance_%d", time.Now().UnixNano())
	createBQTable(t, bq, tableName, bigquery.Schema{
		{Name: config.CBKey, Type: bigquery.StringFieldType},
		{Name: "idx", Type: bigquery.IntegerFieldType},
	})

	groupName := fmt.Sprintf("grp-rebal-%d", time.Now().UnixNano())
	buildPodCfg := func() config.Connector {
		cfg := baseConnectorConfig(t, "live-test", tableName, groupName)
		cfg.Dcp.Dcp.Group.Membership = dcpConfig.DCPGroupMembership{
			Type:           dcpConfig.MembershipTypeCouchbase,
			RebalanceDelay: 2 * time.Second,
			Config: map[string]string{
				"bucket":             "checkpoint-bucket-name",
				"scope":              "_default",
				"collection":         "_default",
				"heartbeatInterval":  "1s",
				"heartbeatTolerance": "3s",
				"monitorInterval":    "1s",
			},
		}
		cfg.Dcp.Metadata = dcpConfig.Metadata{
			Type: dcpConfig.MetadataTypeCouchbase,
			Config: map[string]string{
				"bucket":     "checkpoint-bucket-name",
				"scope":      "_default",
				"collection": "_default",
			},
		}
		cfg.Dcp.Checkpoint.Type = "manual"
		cfg.BigQuery.Bulk.BufferFlushTickerDuration = 100 * time.Millisecond
		cfg.BigQuery.Bulk.QueryExecuteTickerDuration = 300 * time.Millisecond
		return cfg
	}

	conn1, err := dcpbq.NewConnectorBuilder(buildPodCfg()).Build()
	require.NoError(t, err)
	conn2, err := dcpbq.NewConnectorBuilder(buildPodCfg()).Build()
	require.NoError(t, err)

	stop1 := startConnectorAsync(t, conn1)
	stop2 := startConnectorAsync(t, conn2)

	// Wait briefly for both pods to join membership, then write first 50 docs.
	time.Sleep(3 * time.Second)
	for i := range 50 {
		_, err := cbColl.Upsert(fmt.Sprintf("rebal-a-%d", i), map[string]any{"idx": i}, nil)
		require.NoError(t, err)
	}

	require.Eventually(t, func() bool {
		n, qErr := queryCount(t, bq, tableName)
		return qErr == nil && n >= 50
	}, 30*time.Second, 250*time.Millisecond)

	// Scale down pod 2 to trigger Couchbase membership rebalance onto pod 1, then stream 50 more docs.
	stop2()
	for i := range 50 {
		_, err := cbColl.Upsert(fmt.Sprintf("rebal-b-%d", i), map[string]any{"idx": 50 + i}, nil)
		require.NoError(t, err)
	}

	require.Eventually(t, func() bool {
		n, qErr := queryCount(t, bq, tableName)
		return qErr == nil && n == 100
	}, 45*time.Second, 250*time.Millisecond)

	stop1()
}

type toggleBlackholeProxy struct {
	ln        net.Listener
	target    string
	blackhole atomic.Bool
	wg        sync.WaitGroup
	mu        sync.Mutex
	conns     []net.Conn
}

func startBlackholeProxy(t *testing.T, target string) *toggleBlackholeProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	p := &toggleBlackholeProxy{ln: ln, target: target}
	p.wg.Add(1)
	go p.serve()
	t.Cleanup(p.Close)
	return p
}

func (p *toggleBlackholeProxy) addr() string { return p.ln.Addr().String() }

func (p *toggleBlackholeProxy) track(c net.Conn) {
	p.mu.Lock()
	p.conns = append(p.conns, c)
	p.mu.Unlock()
}

func (p *toggleBlackholeProxy) serve() {
	defer p.wg.Done()
	for {
		clientConn, err := p.ln.Accept()
		if err != nil {
			return
		}
		p.track(clientConn)
		p.wg.Add(1)
		go func(cc net.Conn) {
			defer p.wg.Done()
			defer func() { _ = cc.Close() }()
			up, err := net.DialTimeout("tcp", p.target, 5*time.Second)
			if err != nil {
				return
			}
			p.track(up)
			defer func() { _ = up.Close() }()

			done := make(chan struct{})
			go func() {
				defer close(done)
				buf := make([]byte, 32*1024)
				for {
					n, rErr := up.Read(buf)
					if n > 0 && !p.blackhole.Load() {
						if _, wErr := cc.Write(buf[:n]); wErr != nil {
							return
						}
					}
					if rErr != nil {
						return
					}
				}
			}()

			buf := make([]byte, 32*1024)
			for {
				n, rErr := cc.Read(buf)
				if n > 0 && !p.blackhole.Load() {
					if _, wErr := up.Write(buf[:n]); wErr != nil {
						break
					}
				}
				if rErr != nil {
					break
				}
			}
			_ = up.Close()
			<-done
		}(clientConn)
	}
}

func (p *toggleBlackholeProxy) Close() {
	_ = p.ln.Close()
	p.mu.Lock()
	for _, c := range p.conns {
		_ = c.Close()
	}
	p.mu.Unlock()
	p.wg.Wait()
}

func TestBoundedShutdownOnBlackholedBigQuery(t *testing.T) {
	flushBucket(t, "live-test")
	bq := newBQClient(t)
	cluster := newCouchbaseCluster(t)
	bucket := cluster.Bucket("live-test")
	require.NoError(t, bucket.WaitUntilReady(15*time.Second, nil))
	cbColl := bucket.DefaultCollection()

	tableName := fmt.Sprintf("blackhole_%d", time.Now().UnixNano())
	createBQTable(t, bq, tableName, bigquery.Schema{
		{Name: config.CBKey, Type: bigquery.StringFieldType},
		{Name: "v", Type: bigquery.IntegerFieldType},
	})

	target := strings.TrimPrefix(strings.TrimPrefix(bqEndpoint(), "http://"), "https://")
	if idx := strings.IndexByte(target, '/'); idx >= 0 {
		target = target[:idx]
	}
	proxy := startBlackholeProxy(t, target)

	cfg := baseConnectorConfig(t, "live-test", tableName, fmt.Sprintf("grp-blackhole-%d", time.Now().UnixNano()))
	cfg.BigQuery.Endpoint = "http://" + proxy.addr()
	cfg.BigQuery.WriteMode = config.WriteModeAppend
	cfg.BigQuery.RequestTimeout = 60 * time.Second
	cfg.BigQuery.QueryTimeout = 60 * time.Second
	cfg.BigQuery.Bulk.MaxBufferSize = 5
	cfg.BigQuery.Bulk.BufferFlushTickerDuration = 100 * time.Millisecond
	cfg.BigQuery.Bulk.ConcurrentRequest = 2

	conn, err := dcpbq.NewConnectorBuilder(cfg).Build()
	require.NoError(t, err)

	startDone := make(chan struct{})
	go func() {
		defer close(startDone)
		conn.Start()
	}()

	// Allow DCP stream to open, then blackhole BigQuery traffic and send mutations.
	time.Sleep(1500 * time.Millisecond)
	proxy.blackhole.Store(true)
	for i := range 10 {
		_, err := cbColl.Upsert("bh-"+strconv.Itoa(i), map[string]any{"v": i}, nil)
		require.NoError(t, err)
	}

	// Give the connector time to enter an in-flight BigQuery HTTP request against the blackhole proxy.
	time.Sleep(1 * time.Second)

	closeStart := time.Now()
	conn.Close()
	select {
	case <-startDone:
	case <-time.After(25 * time.Second):
		t.Fatal("connector did not exit within bounded shutdown window on blackholed BigQuery")
	}
	elapsed := time.Since(closeStart)
	t.Logf("bounded shutdown on blackholed BigQuery completed in %s", elapsed)
	assert.Less(t, elapsed, 22*time.Second, "shutdown should be bounded by the 15s drain timer rather than 60s request timeout")
}

func TestMultiPodCoordinatedMergeWithDcpStorage(t *testing.T) {
	flushBucket(t, "live-test")
	bq := newBQClient(t)
	cluster := newCouchbaseCluster(t)
	bucket := cluster.Bucket("live-test")
	require.NoError(t, bucket.WaitUntilReady(15*time.Second, nil))
	cbColl := bucket.DefaultCollection()

	tableName := fmt.Sprintf("multipod_coord_%d", time.Now().UnixNano())
	createBQTable(t, bq, tableName, bigquery.Schema{
		{Name: config.CBKey, Type: bigquery.StringFieldType},
		{Name: "seq", Type: bigquery.IntegerFieldType},
		{Name: "tag", Type: bigquery.StringFieldType},
	})

	groupName := fmt.Sprintf("grp-multipod-%d", time.Now().UnixNano())
	metricPort := freePort(t)

	newPodCfg := func(memberNum int, enableAPI bool) config.Connector {
		cfg := baseConnectorConfig(t, "live-test", tableName, groupName)
		cfg.Dcp.Dcp.Group.Membership = dcpConfig.DCPGroupMembership{
			Type:         "static",
			MemberNumber: memberNum,
			TotalMembers: 2,
		}
		cfg.Dcp.Storage = dcpConfig.Storage{
			Target:               dcpConfig.StorageTargetAuto,
			DefaultWatchInterval: 100 * time.Millisecond,
		}
		cfg.BigQuery.Bulk.MaxBufferSize = 50
		cfg.BigQuery.Bulk.BufferFlushTickerDuration = 100 * time.Millisecond
		cfg.BigQuery.Bulk.QueryExecuteTickerDuration = 300 * time.Millisecond
		cfg.BigQuery.Bulk.QueryExecuteThresholdCount = 500
		cfg.BigQuery.Bulk.MergeCoordination = config.MergeCoordination{
			MinInterval:     250 * time.Millisecond,
			LeaseTTL:        10 * time.Second,
			LockWaitTimeout: 10 * time.Second,
			WatchInterval:   100 * time.Millisecond,
		}
		if enableAPI {
			cfg.Dcp.API.Disabled = false
			cfg.Dcp.API.Port = metricPort
		}
		return cfg
	}

	conn1, err := dcpbq.NewConnectorBuilder(newPodCfg(1, true)).Build()
	require.NoError(t, err)
	conn2, err := dcpbq.NewConnectorBuilder(newPodCfg(2, false)).Build()
	require.NoError(t, err)

	stop1 := startConnectorAsync(t, conn1)
	stop2 := startConnectorAsync(t, conn2)

	const totalDocs = 40
	for i := range totalDocs {
		_, err := cbColl.Upsert(fmt.Sprintf("mp-%d", i), map[string]any{"seq": i, "tag": "v1"}, nil)
		require.NoError(t, err)
	}
	// Update a subset and delete 5 keys to exercise coordinated upserts + deletes across both pods.
	for i := range 10 {
		_, err := cbColl.Upsert(fmt.Sprintf("mp-%d", i), map[string]any{"seq": i + 100, "tag": "v2"}, nil)
		require.NoError(t, err)
	}
	for i := 35; i < totalDocs; i++ {
		_, err := cbColl.Remove(fmt.Sprintf("mp-%d", i), nil)
		require.NoError(t, err)
	}

	expectedCount := int64(totalDocs - 5)
	require.Eventually(t, func() bool {
		rows, qErr := queryRows(t, bq, fmt.Sprintf(
			"SELECT `%s`, `seq`, `tag` FROM `%s`.`%s`.`%s`",
			config.CBKey, bqProject(), bqDataset(), tableName,
		))
		if qErr != nil || int64(len(rows)) != expectedCount {
			return false
		}
		v2Count := 0
		for _, r := range rows {
			k, _ := r[config.CBKey].(string)
			if strings.HasPrefix(k, "_connector:") {
				t.Errorf("internal go-dcp storage key %q leaked into BigQuery", k)
				return false
			}
			if r["tag"] == "v2" {
				v2Count++
			}
		}
		return v2Count == 10
	}, 45*time.Second, 300*time.Millisecond)

	// Both pods must observe the shared MergeState persisted in Couchbase via go-dcp storage Watch.
	require.Eventually(t, func() bool {
		st1, ok1 := conn1.GetBulk().LastMergeState()
		st2, ok2 := conn2.GetBulk().LastMergeState()
		return ok1 && ok2 && st1.Revision >= 2 && st2.Revision >= 2 &&
			st1.TableId == tableName && st2.TableId == tableName &&
			!st1.LastMergeAt.IsZero() && !st2.LastMergeAt.IsZero()
	}, 15*time.Second, 150*time.Millisecond)

	// Verify /metrics exposes go-dcp v1.4.4 storage metrics alongside BigQuery connector metrics.
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet,
		fmt.Sprintf("http://127.0.0.1:%d/metrics", metricPort), nil)
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	bodyBytes, err := io.ReadAll(resp.Body)
	require.NoError(t, resp.Body.Close())
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	body := string(bodyBytes)
	for _, metricName := range []string{
		"cbgo_storage_operations_total",
		"cbgo_storage_operation_duration_seconds_total",
		"cbgo_storage_active_watchers",
		"cbgo_bigquery_connector_merge_queries_total",
	} {
		assert.Contains(t, body, metricName)
	}
	assert.Regexp(t, `cbgo_storage_active_watchers\{[^}]*\}\s+1`, body, "pod 1 must have 1 active merge state watcher")
	assert.Equal(t, uint64(0), conn1.GetBulk().SnapshotMetrics().MergeQueriesError)
	assert.Equal(t, uint64(0), conn2.GetBulk().SnapshotMetrics().MergeQueriesError)

	stop1()
	stop2()
	assert.Empty(t, listTableNamesWithPrefix(t, bq, tableName+"_tmp_"), "all temporary staging tables must be cleaned up")
}
