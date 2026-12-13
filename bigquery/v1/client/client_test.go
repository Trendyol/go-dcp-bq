package client

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"cloud.google.com/go/bigquery"
	_bq "github.com/Trendyol/go-dcp-bq/bigquery"
	"github.com/Trendyol/go-dcp-bq/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBuildClientOptions(t *testing.T) {
	opts, err := BuildClientOptions(config.BigQuery{WithoutAuthentication: true, Endpoint: "http://127.0.0.1:9050"})
	require.NoError(t, err)
	assert.Len(t, opts, 2)

	opts, err = BuildClientOptions(config.BigQuery{CredentialsJSON: `{"type":"service_account"}`})
	require.NoError(t, err)
	assert.Len(t, opts, 1)

	opts, err = BuildClientOptions(config.BigQuery{CredentialsFile: "/tmp/cred.json"})
	require.NoError(t, err)
	assert.Len(t, opts, 1)

	opts, err = BuildClientOptions(config.BigQuery{})
	require.NoError(t, err)
	assert.Empty(t, opts)
}

func TestBigQueryClient_HTTPRoundTrips(t *testing.T) {
	var insertCalls, createCalls, deleteCalls, queryCalls atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		p := r.URL.Path

		switch {
		case r.Method == http.MethodGet && strings.HasSuffix(p, "/tables/target"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"tableReference": map[string]any{"projectId": "p1", "datasetId": "d1", "tableId": "target"},
				"schema": map[string]any{
					"fields": []map[string]any{
						{"name": "__cb_key", "type": "STRING", "mode": "REQUIRED"},
						{"name": "name", "type": "STRING", "mode": "NULLABLE"},
					},
				},
			})

		case r.Method == http.MethodPost && strings.HasSuffix(p, "/tables"):
			createCalls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"tableReference": map[string]any{"projectId": "p1", "datasetId": "d1_stg", "tableId": "target_stg_1"},
			})

		case r.Method == http.MethodDelete && strings.Contains(p, "/tables/"):
			deleteCalls.Add(1)
			w.WriteHeader(http.StatusNoContent)

		case r.Method == http.MethodPost && strings.HasSuffix(p, "/insertAll"):
			insertCalls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{})

		case r.Method == http.MethodPost && strings.HasSuffix(p, "/jobs"):
			queryCalls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jobReference": map[string]any{"projectId": "p1", "jobId": "job-1", "location": "EU"},
				"status":       map[string]any{"state": "DONE"},
			})

		case r.Method == http.MethodGet && strings.Contains(p, "/jobs/job-1"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jobReference": map[string]any{"projectId": "p1", "jobId": "job-1", "location": "EU"},
				"status":       map[string]any{"state": "DONE"},
			})

		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cfg := config.BigQuery{
		ProjectId:             "p1",
		DatasetId:             "d1",
		TableId:               "target",
		StagingDatasetId:      "d1_stg",
		Location:              "EU",
		Endpoint:              srv.URL,
		WithoutAuthentication: true,
		IgnoreUnknownValues:   true,
	}

	c, err := NewBigQueryClient(context.Background(), cfg)
	require.NoError(t, err)
	defer func() { assert.NoError(t, c.Close()) }()

	cols, err := c.GetTableColumns(context.Background(), "p1", "d1", "target")
	require.NoError(t, err)
	assert.Equal(t, []string{"__cb_key", "name"}, cols)

	stgID, err := c.CreateTemporaryTable("p1", "d1", "target")
	require.NoError(t, err)
	assert.Equal(t, "d1_stg", stgID.DatasetId)
	assert.True(t, strings.HasPrefix(stgID.TableName, "target_stg_"))
	assert.Equal(t, int32(1), createCalls.Load())

	tbl := c.GetTable("p1", "d1", "target")
	savers := []bigquery.ValueSaver{
		_bq.NewRow(map[string]any{"__cb_key": "k1", "name": "a"}, _bq.OperationUpsert),
		_bq.NewRow(map[string]any{"__cb_key": "k2", "name": "b"}, _bq.OperationUpsert),
		_bq.NewRow(map[string]any{"__cb_key": "k3", "name": "c"}, _bq.OperationUpsert),
	}
	require.NoError(t, c.BatchInsert(context.Background(), tbl, savers, 2))
	assert.Equal(t, int32(2), insertCalls.Load())
	require.NoError(t, c.BatchInsert(context.Background(), tbl, nil, 2))
	assert.Error(t, c.Insert(context.Background(), nil, savers))

	require.NoError(t, c.ExecuteQuery(context.Background(), "SELECT 1"))
	assert.Equal(t, int32(1), queryCalls.Load())

	require.NoError(t, c.DeleteTable(context.Background(), *stgID))
	assert.Equal(t, int32(1), deleteCalls.Load())
}
