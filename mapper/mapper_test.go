package mapper

import (
	"testing"
	"time"

	"github.com/Trendyol/go-dcp-bq/bigquery"
	"github.com/Trendyol/go-dcp-bq/config"
	"github.com/Trendyol/go-dcp-bq/couchbase"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDefaultMapper(t *testing.T) {
	dm := NewDefaultMapper()
	now := time.Now().UTC().Truncate(time.Second)

	events := []couchbase.Event{
		couchbase.NewMutateEvent(nil, []byte("k1"), []byte(`{"name":"alice","age":30}`), "_default", now, 1, 0),
		couchbase.NewMutateEvent(nil, []byte("k-arr"), []byte(`[{"item":"a"},{"item":"b"}]`), "_default", now, 2, 0),
		couchbase.NewMutateEvent(nil, []byte("k-empty"), nil, "_default", now, 3, 0),
		couchbase.NewMutateEvent(nil, []byte("k-null"), []byte(`null`), "_default", now, 4, 0),
		couchbase.NewDeleteEvent(nil, []byte("k-del"), nil, "_default", now, 5, 0),
		couchbase.NewExpireEvent(nil, []byte("k-exp"), nil, "_default", now, 6, 0),
	}

	rows, err := dm.TransformEvents(events)
	require.NoError(t, err)
	require.Len(t, rows, 7)

	assert.Equal(t, "k1", rows[0].Data[config.CBKey])
	assert.Equal(t, "alice", rows[0].Data["name"])
	assert.Equal(t, bigquery.OperationUpsert, rows[0].OperationType)

	assert.Equal(t, "a", rows[1].Data["item"])
	assert.Equal(t, "b", rows[2].Data["item"])
	assert.Equal(t, "k-arr", rows[2].Data[config.CBKey])

	assert.Equal(t, "k-empty", rows[3].Data[config.CBKey])
	assert.Equal(t, "k-null", rows[4].Data[config.CBKey])

	assert.Equal(t, bigquery.OperationDelete, rows[5].OperationType)
	assert.Equal(t, "k-del", rows[5].Key)
	assert.Equal(t, bigquery.OperationDelete, rows[6].OperationType)
	assert.Equal(t, "k-exp", rows[6].Key)

	// Invalid JSON returns an error.
	_, err = dm.TransformEvents([]couchbase.Event{
		couchbase.NewMutateEvent(nil, []byte("bad"), []byte(`{broken`), "_default", now, 7, 0),
	})
	require.Error(t, err)
}

func TestCustomFieldMapper(t *testing.T) {
	m := New(&Config{
		Mappings: map[string]string{
			"user.name":        "profile.full_name",
			"user.age":         "age",
			"missing.field":    "ignored",
			"user.name.deeper": "also_ignored",
		},
	})
	now := time.Now().UTC().Truncate(time.Second)

	rows, err := m.TransformEvents([]couchbase.Event{
		couchbase.NewMutateEvent(nil, []byte("u1"), []byte(`{"user":{"name":"bob","age":42}}`), "_default", now, 1, 0),
		couchbase.NewMutateEvent(nil, []byte("u-arr"), []byte(`[{"user":{"name":"c"}},{"user":{"name":"d"}}]`), "_default", now, 2, 0),
		couchbase.NewMutateEvent(nil, []byte("u-empty"), nil, "_default", now, 3, 0),
		couchbase.NewDeleteEvent(nil, []byte("u-del"), nil, "_default", now, 4, 0),
	})
	require.NoError(t, err)
	require.Len(t, rows, 5)

	assert.Equal(t, "u1", rows[0].Data[config.CBKey])
	assert.Equal(t, float64(42), rows[0].Data["age"])
	assert.Equal(t, map[string]any{"full_name": "bob"}, rows[0].Data["profile"])
	assert.Equal(t, bigquery.OperationDelete, rows[4].OperationType)

	// Invalid JSON returns error.
	_, err = m.TransformEvents([]couchbase.Event{
		couchbase.NewMutateEvent(nil, []byte("bad"), []byte("not-json"), "_default", now, 5, 0),
	})
	require.Error(t, err)

	// Nil config does not panic.
	nilMapper := New(nil)
	rows, err = nilMapper.TransformEvents([]couchbase.Event{
		couchbase.NewMutateEvent(nil, []byte("k"), []byte(`{"a":1}`), "_default", now, 6, 0),
	})
	require.NoError(t, err)
	require.Len(t, rows, 1)
	assert.Equal(t, "k", rows[0].Data[config.CBKey])

	// Helper error cases.
	_, err = getNestedValue(map[string]any{}, "")
	assert.Error(t, err)
	assert.Error(t, setNestedValue(map[string]any{}, "", 1))
	assert.Error(t, setNestedValue(map[string]any{"a": "scalar"}, "a.b", 1))
}
