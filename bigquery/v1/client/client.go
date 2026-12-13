package client

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"cloud.google.com/go/bigquery"
	_bq "github.com/Trendyol/go-dcp-bq/bigquery"
	"github.com/Trendyol/go-dcp-bq/config"
	"github.com/google/uuid"
	"google.golang.org/api/option"
)

const (
	defaultMetaTimeout       = 15 * time.Second
	defaultStagingExpiration = 48 * time.Hour
)

type Client interface {
	// Insert appends the data to the given table.
	Insert(ctx context.Context, table *bigquery.Table, data any) error
	// BatchInsert inserts data into a table in chunks.
	BatchInsert(ctx context.Context, table *bigquery.Table, data []bigquery.ValueSaver, chunkSize int) error
	// GetTable returns the table handle for the given project, dataset, and table name.
	GetTable(projectId, datasetId, tableName string) *bigquery.Table
	// CreateTemporaryTable creates a staging table matching the target table schema plus tracking columns.
	CreateTemporaryTable(projectId, datasetId, tableName string) (*_bq.Identifier, error)
	// DeleteTable deletes a table (used to clean up temporary staging tables after MERGE).
	DeleteTable(ctx context.Context, id _bq.Identifier) error
	// ExecuteQuery executes a SQL query and waits for completion.
	ExecuteQuery(ctx context.Context, sql string) error
	// GetTableColumns returns column names for a table (and verifies the table exists).
	GetTableColumns(ctx context.Context, projectId, datasetId, tableName string) ([]string, error)
	// Close releases underlying BigQuery client resources.
	Close() error
}

type bqClient struct {
	bigqueryClient         *bigquery.Client
	location               string
	stagingDatasetId       string
	stagingTableExpiration time.Duration
	ignoreUnknownValues    bool
	skipInvalidRows        bool
}

// BuildClientOptions constructs google.golang.org/api client options from BigQuery configuration.
func BuildClientOptions(cfg config.BigQuery) ([]option.ClientOption, error) {
	var opts []option.ClientOption

	switch {
	case cfg.WithoutAuthentication:
		opts = append(opts, option.WithoutAuthentication())
	case strings.TrimSpace(cfg.CredentialsJSON) != "":
		//nolint:staticcheck // Explicit YAML credentialsJson option.
		opts = append(opts, option.WithCredentialsJSON([]byte(cfg.CredentialsJSON)))
	case strings.TrimSpace(cfg.CredentialsFile) != "":
		//nolint:staticcheck // Explicit YAML credentialsFile option.
		opts = append(opts, option.WithCredentialsFile(strings.TrimSpace(cfg.CredentialsFile)))
	}

	if ep := strings.TrimSpace(cfg.Endpoint); ep != "" {
		opts = append(opts, option.WithEndpoint(ep))
	}

	return opts, nil
}

func NewBigQueryClient(ctx context.Context, cfg config.BigQuery) (Client, error) {
	opts, err := BuildClientOptions(cfg)
	if err != nil {
		return nil, err
	}

	projectID := strings.TrimSpace(cfg.ProjectId)
	if projectID == "" {
		projectID = bigquery.DetectProjectID
	}

	client, err := bigquery.NewClient(ctx, projectID, opts...)
	if err != nil {
		return nil, fmt.Errorf("failed to create bigquery client: %s", config.SanitizeCredentialsInText(err.Error()))
	}

	loc := strings.TrimSpace(cfg.Location)
	if loc != "" {
		client.Location = loc
	}

	expiration := cfg.StagingTableExpiration
	if expiration <= 0 {
		expiration = defaultStagingExpiration
	}

	return &bqClient{
		bigqueryClient:         client,
		location:               loc,
		stagingDatasetId:       cfg.EffectiveStagingDatasetId(),
		stagingTableExpiration: expiration,
		ignoreUnknownValues:    cfg.IgnoreUnknownValues,
		skipInvalidRows:        cfg.SkipInvalidRows,
	}, nil
}

func (c *bqClient) BatchInsert(ctx context.Context, table *bigquery.Table, data []bigquery.ValueSaver, chunkSize int) error {
	if len(data) == 0 {
		return nil
	}
	if chunkSize <= 0 {
		chunkSize = len(data)
	}
	for start := 0; start < len(data); start += chunkSize {
		end := min(start+chunkSize, len(data))
		if err := c.Insert(ctx, table, data[start:end]); err != nil {
			return err
		}
	}
	return nil
}

func (c *bqClient) Insert(ctx context.Context, table *bigquery.Table, data any) error {
	if table == nil {
		return errors.New("bigquery table cannot be nil")
	}
	inserter := table.Inserter()
	inserter.IgnoreUnknownValues = c.ignoreUnknownValues
	inserter.SkipInvalidRows = c.skipInvalidRows

	if err := inserter.Put(ctx, data); err != nil {
		return fmt.Errorf("writing to table failed: %w", err)
	}
	return nil
}

func (c *bqClient) GetTable(projectId, datasetId, tableName string) *bigquery.Table {
	return c.bigqueryClient.DatasetInProject(projectId, datasetId).Table(tableName)
}

func (c *bqClient) CreateTemporaryTable(projectId, datasetId, tableName string) (*_bq.Identifier, error) {
	ctx, cancel := context.WithTimeout(context.Background(), defaultMetaTimeout)
	defer cancel()

	temporaryTableId := c.createTemporaryTableId(tableName)
	table := c.GetTable(projectId, datasetId, tableName)
	metadata, err := table.Metadata(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to retrieve target table metadata: %w", err)
	}

	schema := make(bigquery.Schema, 0, len(metadata.Schema)+3)
	hasEventTime := false
	hasOpType := false
	hasSeq := false
	for _, f := range metadata.Schema {
		switch f.Name {
		case config.EventTime:
			hasEventTime = true
		case config.OperationType:
			hasOpType = true
		case config.CBSeq:
			hasSeq = true
		}
		schema = append(schema, f)
	}
	if !hasEventTime {
		schema = append(schema, &bigquery.FieldSchema{
			Name:     config.EventTime,
			Type:     bigquery.TimestampFieldType,
			Required: true,
		})
	}
	if !hasOpType {
		schema = append(schema, &bigquery.FieldSchema{
			Name:     config.OperationType,
			Type:     bigquery.StringFieldType,
			Required: true,
		})
	}
	if !hasSeq {
		schema = append(schema, &bigquery.FieldSchema{
			Name:     config.CBSeq,
			Type:     bigquery.IntegerFieldType,
			Required: true,
		})
	}

	targetStagingDataset := c.stagingDatasetId
	if targetStagingDataset == "" {
		targetStagingDataset = datasetId
	}

	metadataToCreate := &bigquery.TableMetadata{
		Schema:         schema,
		Name:           temporaryTableId,
		ExpirationTime: time.Now().UTC().Add(c.stagingTableExpiration),
	}

	tableRef := c.bigqueryClient.DatasetInProject(projectId, targetStagingDataset).Table(temporaryTableId)
	if err = tableRef.Create(ctx, metadataToCreate); err != nil {
		return nil, err
	}

	return _bq.NewIdentifier(projectId, targetStagingDataset, temporaryTableId), nil
}

func (c *bqClient) DeleteTable(ctx context.Context, id _bq.Identifier) error {
	if c == nil || c.bigqueryClient == nil {
		return nil
	}
	return c.GetTable(id.ProjectId, id.DatasetId, id.TableName).Delete(ctx)
}

func (c *bqClient) ExecuteQuery(ctx context.Context, sql string) error {
	query := c.bigqueryClient.Query(sql)
	if c.location != "" {
		query.Location = c.location
	}
	job, err := query.Run(ctx)
	if err != nil {
		return fmt.Errorf("failed to run query: %w", err)
	}

	status, err := job.Wait(ctx)
	if err != nil {
		return fmt.Errorf("failed to wait for query completion: %w", err)
	}

	if status.Err() != nil {
		return fmt.Errorf("query execution failed: %w", status.Err())
	}

	return nil
}

func (c *bqClient) GetTableColumns(ctx context.Context, projectId, datasetId, tableName string) ([]string, error) {
	table := c.GetTable(projectId, datasetId, tableName)
	metadata, err := table.Metadata(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get table metadata: %w", err)
	}

	columns := make([]string, 0, len(metadata.Schema))
	for _, field := range metadata.Schema {
		columns = append(columns, field.Name)
	}

	return columns, nil
}

func (c *bqClient) Close() error {
	if c == nil || c.bigqueryClient == nil {
		return nil
	}
	return c.bigqueryClient.Close()
}

func (c *bqClient) createTemporaryTableId(tableName string) string {
	return fmt.Sprintf("%s_stg_%s", tableName, strings.ReplaceAll(uuid.New().String(), "-", "_"))
}
