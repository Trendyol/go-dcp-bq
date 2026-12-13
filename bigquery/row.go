package bigquery

import (
	"fmt"
	"time"

	"cloud.google.com/go/bigquery"

	"github.com/Trendyol/go-dcp-bq/config"
	"github.com/Trendyol/go-dcp/models"
)

type OperationType string

const (
	OperationUpsert OperationType = "UPSERT"
	OperationDelete OperationType = "DELETE"
)

type Row struct {
	Ctx           *models.ListenerContext
	Data          map[string]any
	Key           string
	InsertID      string
	OperationType OperationType
	EventTime     time.Time
}

func NewRow(data map[string]any, opType OperationType) *Row {
	return &Row{
		Data:          data,
		OperationType: opType,
	}
}

// EffectiveKey returns the Couchbase document key used for ordering and BigQuery MERGE matching.
func (row *Row) EffectiveKey() string {
	if row == nil {
		return ""
	}
	if row.Key != "" {
		return row.Key
	}
	if row.Data != nil {
		if v, ok := row.Data[config.CBKey]; ok && v != nil {
			return fmt.Sprint(v)
		}
	}
	return ""
}

// Save implements the bigquery.ValueSaver interface for streaming inserts.
func (row *Row) Save() (map[string]bigquery.Value, string, error) {
	values := make(map[string]bigquery.Value, len(row.Data)+2)
	for key, value := range row.Data {
		values[key] = value
	}
	if _, hasKey := values[config.CBKey]; !hasKey && row.Key != "" {
		values[config.CBKey] = row.Key
	}
	values[config.OperationType] = string(row.OperationType)
	values[config.EventTime] = row.EventTime
	return values, row.InsertID, nil
}
