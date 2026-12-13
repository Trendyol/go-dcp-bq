package bigquery

import (
	"testing"
	"time"

	"github.com/Trendyol/go-dcp-bq/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIdentifierValidationAndQuoting(t *testing.T) {
	id := NewIdentifier("my-gcp-project", "analytics_ds", "orders_tbl")
	assert.Equal(t, "my-gcp-project.analytics_ds.orders_tbl", id.ToTableId())
	require.NoError(t, id.Validate())

	quoted, err := id.QuotedTableId()
	require.NoError(t, err)
	assert.Equal(t, "`my-gcp-project`.`analytics_ds`.`orders_tbl`", quoted)

	assert.Error(t, NewIdentifier("bad;proj", "ds", "tbl").Validate())
	assert.Error(t, NewIdentifier("proj", "bad.ds", "tbl").Validate())
	assert.Error(t, NewIdentifier("proj", "ds", "").Validate())
	_, err = NewIdentifier("proj", "ds", "bad`tbl").QuotedTableId()
	assert.Error(t, err)
}

func TestRowSaveAndEffectiveKey(t *testing.T) {
	var nilRow *Row
	assert.Equal(t, "", nilRow.EffectiveKey())

	now := time.Now().UTC().Truncate(time.Second)
	row := NewRow(map[string]any{"name": "alice"}, OperationUpsert)
	row.Key = "doc-1"
	row.InsertID = "doc-1:0:1:0"
	row.EventTime = now
	assert.Equal(t, "doc-1", row.EffectiveKey())

	vals, insertID, err := row.Save()
	require.NoError(t, err)
	assert.Equal(t, "doc-1:0:1:0", insertID)
	assert.Equal(t, "doc-1", vals[config.CBKey])
	assert.Equal(t, "alice", vals["name"])
	assert.Equal(t, string(OperationUpsert), vals[config.OperationType])
	assert.Equal(t, now, vals[config.EventTime])

	// Fallback to Data[__cb_key]
	row2 := NewRow(map[string]any{config.CBKey: "doc-2"}, OperationDelete)
	assert.Equal(t, "doc-2", row2.EffectiveKey())
}

func TestBuildDirectMergeQueryAndBuildQuery(t *testing.T) {
	sql, err := BuildDirectMergeQuery(
		"my-gcp-project",
		"analytics_ds",
		"users",
		"my-gcp-project.analytics_ds.users_stg_1",
		[]string{config.CBKey, config.OperationType, config.EventTime, "name", "age"},
	)
	require.NoError(t, err)
	assert.Contains(t, sql, "MERGE INTO `my-gcp-project`.`analytics_ds`.`users` AS T")
	assert.Contains(t, sql, "USING `my-gcp-project`.`analytics_ds`.`users_stg_1` AS S")
	assert.Contains(t, sql, "WHEN MATCHED AND S.`__operation_type` = 'DELETE' THEN")
	assert.Contains(t, sql, "UPDATE SET `name` = S.`name`, `age` = S.`age`")
	assert.Contains(t, sql, "INSERT (`__cb_key`, `name`, `age`)")

	// Table with only __cb_key omits UPDATE SET clause cleanly.
	keyOnlySQL, err := BuildDirectMergeQuery(
		"my-gcp-project", "ds", "keys_only", "my-gcp-project.ds.stg_1", []string{config.CBKey},
	)
	require.NoError(t, err)
	assert.NotContains(t, keyOnlySQL, "UPDATE SET")
	assert.Contains(t, keyOnlySQL, "INSERT (`__cb_key`)")

	// Invalid identifiers rejected cleanly.
	_, err = BuildDirectMergeQuery("bad;proj", "ds", "t", "p.d.s", []string{"a"})
	assert.Error(t, err)
	_, err = BuildDirectMergeQuery("p", "ds", "t", "bad_source", []string{"a"})
	assert.Error(t, err)
	_, err = BuildDirectMergeQuery("p", "ds", "t", "p.d.bad;s", []string{"a"})
	assert.Error(t, err)
	_, err = BuildDirectMergeQuery("p", "ds", "t", "p.d.s", []string{"bad col"})
	assert.Error(t, err)

	// BuildMergeQuery deduplicates by (__cb_key, __cb_seq DESC) and excludes internal metadata columns.
	mergeSQL, err := BuildMergeQuery(
		"my-gcp-project",
		"analytics_ds",
		"users",
		"my-gcp-project.analytics_ds.users_stg_1",
		[]string{config.CBKey, config.OperationType, config.EventTime, config.CBSeq, "name", "age"},
	)
	require.NoError(t, err)
	assert.Contains(t, mergeSQL, "ROW_NUMBER() OVER (PARTITION BY `__cb_key` ORDER BY `__cb_seq` DESC) AS `__cb_row_num`")
	assert.Contains(t, mergeSQL, "SELECT * EXCEPT(`__cb_row_num`)")
	assert.Contains(t, mergeSQL, "FROM `my-gcp-project`.`analytics_ds`.`users_stg_1`")
	assert.Contains(t, mergeSQL, "UPDATE SET `name` = S.`name`, `age` = S.`age`")
	assert.NotContains(t, mergeSQL, "SET `__cb_seq`")

	// BuildStagingDedupQuery deletes superseded rows in place using MAX(__cb_seq).
	dedupSQL, err := BuildStagingDedupQuery("my-gcp-project.analytics_ds.users_stg_1")
	require.NoError(t, err)
	assert.Equal(
		t,
		"DELETE FROM `my-gcp-project`.`analytics_ds`.`users_stg_1` WHERE `__cb_seq` NOT IN "+
			"(SELECT MAX(`__cb_seq`) FROM `my-gcp-project`.`analytics_ds`.`users_stg_1` GROUP BY `__cb_key`)",
		dedupSQL,
	)
	_, err = BuildStagingDedupQuery("bad_ref")
	assert.Error(t, err)

	// Legacy BuildQuery delegates to BuildMergeQuery and backtick-escapes sourceTable.
	legacySQL := BuildQuery("my-gcp-project", "ds", "tbl", "my-gcp-project.ds.stg", []string{"name"})
	assert.Contains(t, legacySQL, "ROW_NUMBER() OVER (PARTITION BY `__cb_key` ORDER BY `__cb_seq` DESC)")
	assert.Contains(t, legacySQL, "FROM `my-gcp-project`.`ds`.`stg`")

	assert.Panics(t, func() {
		BuildQuery("bad;proj", "ds", "tbl", "p.d.s", []string{"name"})
	})
	assert.Panics(t, func() {
		BuildQuery("p", "ds", "tbl", "bad", []string{"name"})
	})
	assert.Panics(t, func() {
		BuildQuery("p", "ds", "tbl", "p.d.s", []string{"bad;col"})
	})
}
