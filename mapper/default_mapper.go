package mapper

import (
	"encoding/json"
	"fmt"

	"github.com/Trendyol/go-dcp-bq/bigquery"
	"github.com/Trendyol/go-dcp-bq/config"
	"github.com/Trendyol/go-dcp-bq/couchbase"
)

// defaultMapper provides a 1:1 mapping implementation preserving the original JSON structure.
type defaultMapper struct{}

func NewDefaultMapper() Service {
	return &defaultMapper{}
}

func (dm *defaultMapper) TransformEvents(events []couchbase.Event) ([]bigquery.Row, error) {
	results := make([]bigquery.Row, 0, len(events))

	for _, event := range events {
		if event.IsDeleted || event.IsExpired {
			key := string(event.Key)
			row := bigquery.NewRow(map[string]any{config.CBKey: key}, bigquery.OperationDelete)
			row.Key = key
			row.EventTime = event.EventTime
			results = append(results, *row)
			continue
		}

		eventRows, err := dm.processEventValue(event)
		if err != nil {
			return nil, fmt.Errorf("failed to process event with key %q: %w", string(event.Key), err)
		}
		results = append(results, eventRows...)
	}

	return results, nil
}

func (dm *defaultMapper) processEventValue(event couchbase.Event) ([]bigquery.Row, error) {
	if len(event.Value) == 0 {
		return dm.createRowsFromData(map[string]any{}, event), nil
	}

	var singleData map[string]any
	if err := json.Unmarshal(event.Value, &singleData); err == nil {
		if singleData == nil {
			singleData = map[string]any{}
		}
		return dm.createRowsFromData(singleData, event), nil
	}

	var arrayData []map[string]any
	if err := json.Unmarshal(event.Value, &arrayData); err != nil {
		return nil, fmt.Errorf("failed to unmarshal event value as object or array: %w", err)
	}

	results := make([]bigquery.Row, 0, len(arrayData))
	for _, itemData := range arrayData {
		results = append(results, dm.createRowsFromData(itemData, event)...)
	}
	return results, nil
}

func (dm *defaultMapper) createRowsFromData(data map[string]any, event couchbase.Event) []bigquery.Row {
	if data == nil {
		data = make(map[string]any)
	}
	key := string(event.Key)
	row := bigquery.NewRow(data, bigquery.OperationUpsert)
	row.Data[config.CBKey] = key
	row.Key = key
	row.EventTime = event.EventTime
	return []bigquery.Row{*row}
}
