package metric

import (
	"context"
	"testing"
	"time"

	"cloud.google.com/go/bigquery"
	_bq "github.com/Trendyol/go-dcp-bq/bigquery"
	"github.com/Trendyol/go-dcp-bq/bigquery/v1/bulk"
	"github.com/Trendyol/go-dcp-bq/config"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type stubBQClient struct{}

func (stubBQClient) Insert(_ context.Context, _ *bigquery.Table, _ any) error { return nil }
func (stubBQClient) BatchInsert(_ context.Context, _ *bigquery.Table, _ []bigquery.ValueSaver, _ int) error {
	return nil
}
func (stubBQClient) GetTable(_, _, _ string) *bigquery.Table { return &bigquery.Table{} }
func (stubBQClient) CreateTemporaryTable(p, d, t string) (*_bq.Identifier, error) {
	return _bq.NewIdentifier(p, d, t+"_stg"), nil
}
func (stubBQClient) DeleteTable(_ context.Context, _ _bq.Identifier) error { return nil }
func (stubBQClient) ExecuteQuery(_ context.Context, _ string) error        { return nil }
func (stubBQClient) GetTableColumns(_ context.Context, _, _, _ string) ([]string, error) {
	return []string{config.CBKey, "name"}, nil
}
func (stubBQClient) Close() error { return nil }

func TestMetricCollector_ExportsAll23Metrics(t *testing.T) {
	cfg := &config.Connector{
		BigQuery: config.BigQuery{
			ProjectId: "p1",
			DatasetId: "d1",
			TableId:   "t1",
			WriteMode: config.WriteModeMerge,
			Bulk: config.BulkConfiguration{
				QueryExecuteThresholdCount: 1,
			},
		},
	}
	b, err := bulk.NewWithOptions(cfg, func() {}, bulk.Options{Client: stubBQClient{}})
	require.NoError(t, err)
	defer func() { _ = b.Close() }()

	b.RecordMapperDuration(2 * time.Millisecond)
	b.RecordSkippedEvents(1)
	b.ProcessBatch(
		1,
		func(_ int) (time.Time, []_bq.Row) {
			return time.Now().Add(-5 * time.Millisecond), []_bq.Row{
				{Key: "k1", Data: map[string]any{config.CBKey: "k1", "name": "a"}, OperationType: _bq.OperationUpsert, InsertID: "id1"},
			}
		},
		func() {},
		func() {},
	)

	collector := NewMetricCollector(b)
	reg := prometheus.NewRegistry()
	require.NoError(t, reg.Register(collector))

	families, err := reg.Gather()
	require.NoError(t, err)

	names := make(map[string]bool, len(families))
	for _, mf := range families {
		names[mf.GetName()] = true
	}

	expected := []string{
		"cbgo_bigquery_connector_latency_ms_current",
		"cbgo_bigquery_connector_bulk_request_process_latency_ms_current",
		"cbgo_bigquery_connector_bulk_request_size_current",
		"cbgo_bigquery_connector_bulk_request_byte_size_current",
		"cbgo_bigquery_connector_batch_flushes_total",
		"cbgo_bigquery_connector_batch_duration_seconds",
		"cbgo_bigquery_connector_batch_size",
		"cbgo_bigquery_connector_batch_bytes",
		"cbgo_bigquery_connector_rows_inserted_total",
		"cbgo_bigquery_connector_insert_duration_seconds",
		"cbgo_bigquery_connector_merge_queries_total",
		"cbgo_bigquery_connector_merge_duration_seconds",
		"cbgo_bigquery_connector_retried_operations_total",
		"cbgo_bigquery_connector_errors_total",
		"cbgo_bigquery_connector_mapper_duration_seconds",
		"cbgo_bigquery_connector_skipped_events_total",
		"cbgo_bigquery_connector_staged_rows_current",
		"cbgo_bigquery_connector_in_flight_batches",
		"cbgo_bigquery_connector_in_flight_requests",
		"cbgo_bigquery_connector_pending_acks",
		"cbgo_bigquery_connector_slot_waits_total",
		"cbgo_bigquery_connector_key_conflict_waits_total",
		"cbgo_bigquery_connector_sink_handler_errors_total",
	}

	assert.Len(t, expected, 23)
	for _, name := range expected {
		assert.True(t, names[name], "missing metric %s", name)
	}
}

func TestMetricCollector_NilBulkSafety(t *testing.T) {
	collector := NewMetricCollector(nil)
	reg := prometheus.NewRegistry()
	require.NoError(t, reg.Register(collector))
	families, err := reg.Gather()
	require.NoError(t, err)
	assert.NotEmpty(t, families)
}
