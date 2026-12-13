package config

import (
	"encoding/json"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

func TestConnector_ApplyDefaults(t *testing.T) {
	t.Run("applies all defaults", func(t *testing.T) {
		cfg := &Connector{
			BigQuery: BigQuery{DatasetId: "ds_main"},
		}
		cfg.ApplyDefaults()

		assert.Equal(t, DefaultDcpPriority, cfg.Dcp.Dcp.Config.Priority)
		assert.Equal(t, "auto", cfg.Dcp.Checkpoint.Type)
		assert.Equal(t, WriteModeMerge, cfg.BigQuery.WriteMode)
		assert.Equal(t, "ds_main", cfg.BigQuery.StagingDatasetId)
		assert.Equal(t, DefaultStagingTableExpiration, cfg.BigQuery.StagingTableExpiration)
		assert.Equal(t, DefaultRequestTimeout, cfg.BigQuery.RequestTimeout)
		assert.Equal(t, DefaultQueryTimeout, cfg.BigQuery.QueryTimeout)
		assert.Equal(t, DefaultMaxBatchSize, cfg.BigQuery.Bulk.MaxBatchSize)
		assert.Equal(t, DefaultMaxBufferSize, cfg.BigQuery.Bulk.MaxBufferSize)
		assert.Equal(t, DefaultByteSizeLimit, cfg.BigQuery.Bulk.ByteSizeLimit)
		assert.Equal(t, DefaultBufferFlushTickerDuration, cfg.BigQuery.Bulk.BufferFlushTickerDuration)
		assert.Equal(t, DefaultQueryExecuteTickerDuration, cfg.BigQuery.Bulk.QueryExecuteTickerDuration)
		assert.Equal(t, DefaultQueryExecuteThresholdCount, cfg.BigQuery.Bulk.QueryExecuteThresholdCount)
		assert.Equal(t, DefaultConcurrentRequest, cfg.BigQuery.Bulk.ConcurrentRequest)
		assert.Equal(t, DefaultMaxConcurrentInserts, cfg.BigQuery.Bulk.MaxConcurrentInserts)
		assert.Equal(t, DefaultMaxRetries, cfg.BigQuery.RetryPolicy.MaxRetries)
		assert.Equal(t, DefaultMinRetryDelay, cfg.BigQuery.RetryPolicy.MinRetryDelay)
		assert.Equal(t, DefaultMaxRetryDelay, cfg.BigQuery.RetryPolicy.MaxRetryDelay)
	})

	t.Run("preserves custom settings and clamps maxRetryDelay", func(t *testing.T) {
		cfg := &Connector{
			BigQuery: BigQuery{
				DatasetId:        "ds_main",
				StagingDatasetId: "ds_stage",
				WriteMode:        WriteModeAppend,
				RetryPolicy: RetryPolicy{
					MaxRetries:    -1,
					MinRetryDelay: 2 * time.Second,
					MaxRetryDelay: time.Second,
				},
			},
		}
		cfg.Dcp.Dcp.Config.Priority = "low"
		cfg.Dcp.Checkpoint.Type = "manual"
		cfg.ApplyDefaults()

		assert.Equal(t, "low", cfg.Dcp.Dcp.Config.Priority)
		assert.Equal(t, "manual", cfg.Dcp.Checkpoint.Type)
		assert.Equal(t, "ds_stage", cfg.BigQuery.EffectiveStagingDatasetId())
		assert.Equal(t, 0, cfg.BigQuery.RetryPolicy.EffectiveMaxRetries())
		assert.Equal(t, 2*time.Second, cfg.BigQuery.RetryPolicy.MaxRetryDelay)
	})
}

func TestNormalizeHelpers(t *testing.T) {
	cp, err := NormalizeCheckpointType("")
	require.NoError(t, err)
	assert.Equal(t, "auto", cp)
	cp, err = NormalizeCheckpointType("MANUAL")
	require.NoError(t, err)
	assert.Equal(t, "manual", cp)
	_, err = NormalizeCheckpointType("other")
	require.Error(t, err)

	wm, err := NormalizeWriteMode("")
	require.NoError(t, err)
	assert.Equal(t, WriteModeMerge, wm)
	wm, err = NormalizeWriteMode("APPEND")
	require.NoError(t, err)
	assert.Equal(t, WriteModeAppend, wm)
	_, err = NormalizeWriteMode("upsert")
	require.Error(t, err)
}

func TestBulkConfiguration_ParseByteSizeLimit(t *testing.T) {
	tests := []struct {
		name      string
		val       any
		want      int
		expectErr bool
	}{
		{name: "nil defaults", val: nil, want: DefaultByteSizeLimit},
		{name: "int", val: 4096, want: 4096},
		{name: "int64", val: int64(8192), want: 8192},
		{name: "uint64", val: uint64(16384), want: 16384},
		{name: "float64 whole", val: float64(2048), want: 2048},
		{name: "float64 fractional", val: 1.5, expectErr: true},
		{name: "string mb", val: "10mb", want: 10 << 20},
		{name: "string kb", val: "64kb", want: 64 << 10},
		{name: "string gb", val: "1gb", want: 1 << 30},
		{name: "string b", val: "1024b", want: 1024},
		{name: "empty", val: " ", expectErr: true},
		{name: "bad string", val: "nope", expectErr: true},
		{name: "zero", val: 0, expectErr: true},
		{name: "negative string", val: "-1mb", expectErr: true},
		{name: "overflow uint64", val: uint64(maxByteSizeLimit + 1), expectErr: true},
		{name: "overflow string", val: "2gb", expectErr: true},
		{name: "unsupported type", val: struct{}{}, expectErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := BulkConfiguration{ByteSizeLimit: tt.val}
			got, err := b.ParseByteSizeLimit()
			if tt.expectErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tt.want, got)
			}
		})
	}
}

func TestConnector_ValidateAndClone(t *testing.T) {
	var nilCfg *Connector
	assert.Nil(t, nilCfg.Clone())

	valid := func() *Connector {
		return &Connector{
			BigQuery: BigQuery{
				ProjectId: "my-gcp-project",
				DatasetId: "analytics_ds",
				TableId:   "events_tbl",
			},
		}
	}

	assert.NoError(t, valid().Validate())
	cp := valid().Clone()
	assert.Equal(t, "my-gcp-project", cp.BigQuery.ProjectId)
	assert.Equal(t, "analytics_ds", cp.BigQuery.EffectiveStagingDatasetId())

	badCases := []func(*Connector){
		func(c *Connector) { c.Dcp.Checkpoint.Type = "invalid" },
		func(c *Connector) { c.BigQuery.ProjectId = "" },
		func(c *Connector) { c.BigQuery.ProjectId = "bad;drop" },
		func(c *Connector) { c.BigQuery.DatasetId = "" },
		func(c *Connector) { c.BigQuery.DatasetId = "bad.ds" },
		func(c *Connector) { c.BigQuery.TableId = "" },
		func(c *Connector) { c.BigQuery.TableId = "bad table" },
		func(c *Connector) { c.BigQuery.StagingDatasetId = "bad;ds" },
		func(c *Connector) {
			c.BigQuery.CredentialsFile = "a.json"
			c.BigQuery.CredentialsJSON = "{}"
		},
		func(c *Connector) { c.BigQuery.WriteMode = "bad" },
		func(c *Connector) { c.BigQuery.StagingTableExpiration = -time.Second },
		func(c *Connector) { c.BigQuery.RequestTimeout = -time.Second },
		func(c *Connector) { c.BigQuery.QueryTimeout = -time.Second },
		func(c *Connector) { c.BigQuery.Bulk.MaxBatchSize = -1 },
		func(c *Connector) { c.BigQuery.Bulk.MaxBufferSize = maxBufferSizeLimit + 1 },
		func(c *Connector) { c.BigQuery.Bulk.ConcurrentRequest = maxConcurrentRequestLimit + 1 },
		func(c *Connector) { c.BigQuery.Bulk.MaxConcurrentInserts = -1 },
		func(c *Connector) { c.BigQuery.Bulk.BufferFlushTickerDuration = -time.Second },
		func(c *Connector) { c.BigQuery.Bulk.QueryExecuteTickerDuration = -time.Second },
		func(c *Connector) { c.BigQuery.Bulk.QueryExecuteThresholdCount = -1 },
		func(c *Connector) { c.BigQuery.Bulk.ByteSizeLimit = "bad" },
		func(c *Connector) { c.BigQuery.RetryPolicy.MaxRetries = -2 },
		func(c *Connector) { c.BigQuery.RetryPolicy.MinRetryDelay = -time.Millisecond },
		func(c *Connector) { c.BigQuery.RetryPolicy.MaxRetryDelay = -time.Millisecond },
		func(c *Connector) {
			c.BigQuery.RetryPolicy.MinRetryDelay = 2 * time.Second
			c.BigQuery.RetryPolicy.MaxRetryDelay = time.Second
		},
	}

	for i, mutate := range badCases {
		cfg := valid()
		mutate(cfg)
		require.Error(t, cfg.Validate(), "case %d should fail validation", i)
	}
}

func TestRedaction(t *testing.T) {
	assert.Equal(t, "", SanitizeCredentialsInText(""))
	assert.Equal(t,
		`failed (https://user:REDACTED@bq.internal:443/v2) and "http://REDACTED@host/x"`,
		SanitizeCredentialsInText(`failed (https://user:s3cr3t@bq.internal:443/v2) and "http://token@host/x"`),
	)
	assert.Equal(t,
		"plain https://bigquery.googleapis.com/bigquery/v2",
		SanitizeCredentialsInText("plain https://bigquery.googleapis.com/bigquery/v2"),
	)
	assert.Equal(t,
		"nested [https://u:REDACTED@h:443/p(1)[2]{3}], done.",
		SanitizeCredentialsInText("nested [https://u:pw@h:443/p(1)[2]{3}], done."),
	)

	cfg := Connector{
		BigQuery: BigQuery{
			ProjectId:       "proj",
			DatasetId:       "ds",
			TableId:         "tbl",
			CredentialsJSON: `{"private_key":"SUPER_SECRET_KEY"}`,
			Endpoint:        "https://svc:topsecret@proxy.internal:9050",
		},
	}
	raw, err := json.Marshal(cfg.BigQuery)
	require.NoError(t, err)
	assert.NotContains(t, string(raw), "SUPER_SECRET_KEY")
	assert.NotContains(t, string(raw), "topsecret")
	assert.Contains(t, string(raw), redactedValue)
	assert.NotContains(t, cfg.BigQuery.String(), "SUPER_SECRET_KEY")
	assert.Equal(t, slog.KindString, cfg.BigQuery.LogValue().Kind())
	assert.Equal(t, slog.KindGroup, cfg.LogValue().Kind())
}

func TestMergeCoordinationDefaultsAndValidation(t *testing.T) {
	cfg := Connector{
		BigQuery: BigQuery{
			ProjectId: "proj",
			DatasetId: "ds",
			TableId:   "tbl",
			Bulk: BulkConfiguration{
				QueryExecuteTickerDuration: 45 * time.Second,
			},
			QueryTimeout: 3 * time.Minute,
		},
	}
	cfg.ApplyDefaults()
	require.NoError(t, cfg.Validate())
	assert.Equal(t, 45*time.Second, cfg.BigQuery.Bulk.MergeCoordination.MinInterval)
	assert.Equal(t, 45*time.Second, cfg.BigQuery.Bulk.MergeCoordination.EffectiveMinInterval())
	assert.Equal(t, DefaultMergeCoordinationLeaseTTL, cfg.BigQuery.Bulk.MergeCoordination.LeaseTTL)
	assert.Equal(t, 3*time.Minute, cfg.BigQuery.Bulk.MergeCoordination.LockWaitTimeout)
	assert.Equal(t, DefaultMergeCoordinationWatchInterval, cfg.BigQuery.Bulk.MergeCoordination.WatchInterval)

	// MinInterval == -1 explicitly disables cluster cooldown while keeping lease serialization.
	noCooldown := cfg.Clone()
	noCooldown.BigQuery.Bulk.MergeCoordination.MinInterval = -1
	noCooldown.ApplyDefaults()
	require.NoError(t, noCooldown.Validate())
	assert.Equal(t, time.Duration(0), noCooldown.BigQuery.Bulk.MergeCoordination.EffectiveMinInterval())

	// Explicit YAML fields are preserved across ApplyDefaults and ValidateRuntime.
	yamlRaw := `
bucketName: bkt
hosts: ["cb:8091"]
bigQuery:
  projectId: proj
  datasetId: ds
  tableId: tbl
  bulk:
    queryExecuteTickerDuration: 60s
    mergeCoordination:
      minInterval: 10s
      leaseTTL: 45s
      lockWaitTimeout: 2m
      watchInterval: 500ms
`
	var parsed Connector
	require.NoError(t, yaml.Unmarshal([]byte(yamlRaw), &parsed))
	parsed.ApplyDefaults()
	require.NoError(t, parsed.Validate())
	assert.Equal(t, 10*time.Second, parsed.BigQuery.Bulk.MergeCoordination.MinInterval)
	assert.Equal(t, 45*time.Second, parsed.BigQuery.Bulk.MergeCoordination.LeaseTTL)
	assert.Equal(t, 2*time.Minute, parsed.BigQuery.Bulk.MergeCoordination.LockWaitTimeout)
	assert.Equal(t, 500*time.Millisecond, parsed.BigQuery.Bulk.MergeCoordination.WatchInterval)

	// Connector.Clone deep-copies Dcp slices/maps.
	parsed.Dcp.Metric.Labels = map[string]string{"env": "prod"}
	cloned := parsed.Clone()
	cloned.Dcp.Hosts[0] = "mutated:8091"
	cloned.Dcp.Metric.Labels["env"] = "staging"
	assert.Equal(t, "cb:8091", parsed.Dcp.Hosts[0])
	assert.Equal(t, "prod", parsed.Dcp.Metric.Labels["env"])

	bad := []MergeCoordination{
		{MinInterval: -time.Second},
		{LeaseTTL: -time.Second},
		{LeaseTTL: 50 * time.Millisecond},
		{LeaseTTL: 30 * 24 * time.Hour},
		{LockWaitTimeout: -time.Second},
		{WatchInterval: -time.Second},
	}
	for i, mc := range bad {
		c := cfg.Clone()
		c.BigQuery.Bulk.MergeCoordination = mc
		require.Error(t, c.Validate(), "bad mergeCoordination case %d should fail Validate", i)
		require.Error(t, c.BigQuery.ValidateRuntime(), "bad mergeCoordination case %d should fail ValidateRuntime", i)
	}
}
