package mapper

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/Trendyol/go-dcp-bq/bigquery"
	"github.com/Trendyol/go-dcp-bq/config"
	"github.com/Trendyol/go-dcp-bq/couchbase"
)

// Service defines the contract for transforming Couchbase DCP events into BigQuery rows.
type Service interface {
	TransformEvents(events []couchbase.Event) ([]bigquery.Row, error)
}

type Config struct {
	Mappings map[string]string // "source.path" -> "target_field"
}

type service struct {
	config *Config
}

func New(cfg *Config) Service {
	return &service{
		config: cfg,
	}
}

func (s *service) TransformEvents(events []couchbase.Event) ([]bigquery.Row, error) {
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

		eventRows, err := s.processEventValue(event)
		if err != nil {
			return nil, fmt.Errorf("failed to process event with key %q: %w", string(event.Key), err)
		}
		results = append(results, eventRows...)
	}

	return results, nil
}

func (s *service) processEventValue(event couchbase.Event) ([]bigquery.Row, error) {
	if len(event.Value) == 0 {
		return s.transformSingleEvent(map[string]any{}, event), nil
	}

	var singleData map[string]any
	if err := json.Unmarshal(event.Value, &singleData); err == nil {
		if singleData == nil {
			singleData = map[string]any{}
		}
		return s.transformSingleEvent(singleData, event), nil
	}

	var arrayData []map[string]any
	if err := json.Unmarshal(event.Value, &arrayData); err != nil {
		return nil, fmt.Errorf("failed to unmarshal event value as object or array: %w", err)
	}

	results := make([]bigquery.Row, 0, len(arrayData))
	for _, itemData := range arrayData {
		results = append(results, s.transformSingleEvent(itemData, event)...)
	}
	return results, nil
}

func (s *service) transformSingleEvent(data map[string]any, event couchbase.Event) []bigquery.Row {
	transformed := s.transform(data)
	key := string(event.Key)
	transformed.Data[config.CBKey] = key
	transformed.Key = key
	transformed.EventTime = event.EventTime
	return []bigquery.Row{*transformed}
}

func (s *service) transform(doc map[string]any) *bigquery.Row {
	result := make(map[string]any)
	if s.config != nil {
		for sourcePath, targetField := range s.config.Mappings {
			value, err := getNestedValue(doc, sourcePath)
			if err != nil {
				continue
			}
			_ = setNestedValue(result, targetField, value)
		}
	}
	return bigquery.NewRow(result, bigquery.OperationUpsert)
}

func getNestedValue(doc map[string]any, path string) (any, error) {
	if path == "" {
		return nil, errors.New("path cannot be empty")
	}

	parts := strings.Split(path, ".")
	var current any = doc

	for _, part := range parts {
		m, ok := current.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("expected object at path: %s", path)
		}
		value, exists := m[part]
		if !exists {
			return nil, fmt.Errorf("field not found: %s", path)
		}
		current = value
	}

	return current, nil
}

func setNestedValue(doc map[string]any, path string, value any) error {
	if path == "" {
		return errors.New("path cannot be empty")
	}

	parts := strings.Split(path, ".")
	current := doc

	for i, part := range parts {
		if i == len(parts)-1 {
			current[part] = value
			continue
		}
		if _, ok := current[part]; !ok {
			current[part] = make(map[string]any)
		}
		next, ok := current[part].(map[string]any)
		if !ok {
			return fmt.Errorf("cannot set nested value: %s is not a map", part)
		}
		current = next
	}

	return nil
}
