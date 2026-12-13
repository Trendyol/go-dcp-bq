package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/Trendyol/go-dcp/config"
)

const (
	CBKey         = "__cb_key"
	OperationType = "__operation_type"
	EventTime     = "__event_time"
	CBSeq         = "__cb_seq"

	WriteModeMerge  = "merge"
	WriteModeAppend = "append"

	DefaultMaxBatchSize                   = 500
	DefaultMaxBufferSize                  = 5_000
	DefaultByteSizeLimit                  = 10 * 1024 * 1024 // 10 MiB
	DefaultBufferFlushTickerDuration      = 5 * time.Second
	DefaultQueryExecuteTickerDuration     = 30 * time.Second
	DefaultQueryExecuteThresholdCount     = 50_000
	DefaultConcurrentRequest              = 4
	DefaultMaxConcurrentInserts           = 20
	DefaultStagingTableExpiration         = 48 * time.Hour
	DefaultRequestTimeout                 = 30 * time.Second
	DefaultQueryTimeout                   = 5 * time.Minute
	DefaultMaxRetries                     = 3
	DefaultMinRetryDelay                  = 200 * time.Millisecond
	DefaultMaxRetryDelay                  = 5 * time.Second
	DefaultDcpPriority                    = "high"
	DefaultMergeCoordinationLeaseTTL      = time.Minute
	DefaultMergeCoordinationWatchInterval = time.Second
	MinMergeCoordinationLeaseTTL          = 150 * time.Millisecond

	checkpointTypeAuto   = "auto"
	checkpointTypeManual = "manual"

	maxBatchSizeLimit            = 100_000
	maxBufferSizeLimit           = 1_000_000
	maxByteSizeLimit             = 1 << 30 // 1 GiB
	maxConcurrentRequestLimit    = 256
	maxRetriesLimit              = 100
	maxMergeCoordinationLeaseTTL = 29 * 24 * time.Hour // matches go-dcp storage.LeaseManager limit
)

var validBQIdentifier = regexp.MustCompile(`^[a-zA-Z0-9_][a-zA-Z0-9_-]*$`)

// RetryPolicy configures application-level retries for transient BigQuery API errors.
// Set MaxRetries to -1 to disable application-level retries.
type RetryPolicy struct {
	MaxRetries    int           `yaml:"maxRetries,omitempty" mapstructure:"maxRetries"`
	MinRetryDelay time.Duration `yaml:"minRetryDelay,omitempty" mapstructure:"minRetryDelay"`
	MaxRetryDelay time.Duration `yaml:"maxRetryDelay,omitempty" mapstructure:"maxRetryDelay"`
}

type BigQuery struct {
	ProjectId              string            `yaml:"projectId" mapstructure:"projectId"`
	DatasetId              string            `yaml:"datasetId" mapstructure:"datasetId"`
	TableId                string            `yaml:"tableId" mapstructure:"tableId"`
	StagingDatasetId       string            `yaml:"stagingDatasetId,omitempty" mapstructure:"stagingDatasetId"`
	CredentialsFile        string            `yaml:"credentialsFile,omitempty" mapstructure:"credentialsFile"`
	CredentialsJSON        string            `yaml:"credentialsJson,omitempty" mapstructure:"credentialsJson"`
	Endpoint               string            `yaml:"endpoint,omitempty" mapstructure:"endpoint"`
	Location               string            `yaml:"location,omitempty" mapstructure:"location"`
	WriteMode              string            `yaml:"writeMode,omitempty" mapstructure:"writeMode"`
	StagingTableExpiration time.Duration     `yaml:"stagingTableExpiration,omitempty" mapstructure:"stagingTableExpiration"`
	RequestTimeout         time.Duration     `yaml:"requestTimeout,omitempty" mapstructure:"requestTimeout"`
	QueryTimeout           time.Duration     `yaml:"queryTimeout,omitempty" mapstructure:"queryTimeout"`
	Bulk                   BulkConfiguration `yaml:"bulk" mapstructure:"bulk"`
	RetryPolicy            RetryPolicy       `yaml:"retryPolicy,omitempty" mapstructure:"retryPolicy"`
	WithoutAuthentication  bool              `yaml:"withoutAuthentication,omitempty" mapstructure:"withoutAuthentication"`
	DisableInsertID        bool              `yaml:"disableInsertId,omitempty" mapstructure:"disableInsertId"`
	IgnoreUnknownValues    bool              `yaml:"ignoreUnknownValues,omitempty" mapstructure:"ignoreUnknownValues"`
	SkipInvalidRows        bool              `yaml:"skipInvalidRows,omitempty" mapstructure:"skipInvalidRows"`
}

// MergeCoordination configures multi-pod BigQuery MERGE pacing and serialization backed by
// go-dcp's internal connector KV storage (reusing existing Couchbase connections).
type MergeCoordination struct {
	Disabled        bool          `yaml:"disabled,omitempty" mapstructure:"disabled"`
	MinInterval     time.Duration `yaml:"minInterval,omitempty" mapstructure:"minInterval"`
	LeaseTTL        time.Duration `yaml:"leaseTTL,omitempty" mapstructure:"leaseTTL"`
	LockWaitTimeout time.Duration `yaml:"lockWaitTimeout,omitempty" mapstructure:"lockWaitTimeout"`
	WatchInterval   time.Duration `yaml:"watchInterval,omitempty" mapstructure:"watchInterval"`
}

type BulkConfiguration struct {
	ByteSizeLimit              any               `yaml:"byteSizeLimit,omitempty" mapstructure:"byteSizeLimit"`
	MaxBatchSize               int               `yaml:"maxBatchSize" mapstructure:"maxBatchSize"`
	MaxBufferSize              int               `yaml:"maxBufferSize" mapstructure:"maxBufferSize"`
	ConcurrentRequest          int               `yaml:"concurrentRequest,omitempty" mapstructure:"concurrentRequest"`
	MaxConcurrentInserts       int               `yaml:"maxConcurrentInserts,omitempty" mapstructure:"maxConcurrentInserts"`
	BufferFlushTickerDuration  time.Duration     `yaml:"bufferFlushTickerDuration" mapstructure:"bufferFlushTickerDuration"`
	QueryExecuteTickerDuration time.Duration     `yaml:"queryExecuteTickerDuration" mapstructure:"queryExecuteTickerDuration"`
	QueryExecuteThresholdCount int               `yaml:"queryExecuteThresholdCount" mapstructure:"queryExecuteThresholdCount"`
	MergeCoordination          MergeCoordination `yaml:"mergeCoordination,omitempty" mapstructure:"mergeCoordination"`
}

type Connector struct {
	BigQuery BigQuery   `yaml:"bigQuery" mapstructure:"bigQuery"`
	Dcp      config.Dcp `yaml:",inline" mapstructure:",squash"`
}

// NormalizeCheckpointType normalizes and validates checkpoint.type.
// Empty values default to go-dcp's native "auto" ack-gated checkpointing.
func NormalizeCheckpointType(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", checkpointTypeAuto:
		return checkpointTypeAuto, nil
	case checkpointTypeManual:
		return checkpointTypeManual, nil
	default:
		return "", fmt.Errorf("invalid checkpoint.type %q: must be %q or %q", raw, checkpointTypeAuto, checkpointTypeManual)
	}
}

// NormalizeWriteMode normalizes and validates bigQuery.writeMode ("merge" or "append").
func NormalizeWriteMode(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", WriteModeMerge:
		return WriteModeMerge, nil
	case WriteModeAppend:
		return WriteModeAppend, nil
	default:
		return "", fmt.Errorf("invalid bigQuery.writeMode %q: must be %q or %q", raw, WriteModeMerge, WriteModeAppend)
	}
}

// Clone returns a deep copy of the configuration so callers' structs are never mutated.
func (c *Connector) Clone() *Connector {
	if c == nil {
		return nil
	}
	cp := *c
	if clonedDcp := c.Dcp.Clone(); clonedDcp != nil {
		cp.Dcp = *clonedDcp
	}
	return &cp
}

func (c *Connector) ApplyDefaults() {
	if strings.TrimSpace(c.Dcp.Dcp.Config.Priority) == "" {
		c.Dcp.Dcp.Config.Priority = DefaultDcpPriority
	}
	if strings.TrimSpace(c.Dcp.Checkpoint.Type) == "" {
		c.Dcp.Checkpoint.Type = checkpointTypeAuto
	}
	c.BigQuery.ApplyDefaults()
}

func (b *BigQuery) ApplyDefaults() {
	if strings.TrimSpace(b.WriteMode) == "" {
		b.WriteMode = WriteModeMerge
	}
	if strings.TrimSpace(b.StagingDatasetId) == "" {
		b.StagingDatasetId = b.DatasetId
	}
	if b.StagingTableExpiration == 0 {
		b.StagingTableExpiration = DefaultStagingTableExpiration
	}
	if b.RequestTimeout == 0 {
		b.RequestTimeout = DefaultRequestTimeout
	}
	if b.QueryTimeout == 0 {
		b.QueryTimeout = DefaultQueryTimeout
	}

	if b.Bulk.MaxBatchSize == 0 {
		b.Bulk.MaxBatchSize = DefaultMaxBatchSize
	}
	if b.Bulk.MaxBufferSize == 0 {
		b.Bulk.MaxBufferSize = DefaultMaxBufferSize
	}
	if b.Bulk.ByteSizeLimit == nil {
		b.Bulk.ByteSizeLimit = DefaultByteSizeLimit
	}
	if b.Bulk.BufferFlushTickerDuration == 0 {
		b.Bulk.BufferFlushTickerDuration = DefaultBufferFlushTickerDuration
	}
	if b.Bulk.QueryExecuteTickerDuration == 0 {
		b.Bulk.QueryExecuteTickerDuration = DefaultQueryExecuteTickerDuration
	}
	if b.Bulk.QueryExecuteThresholdCount == 0 {
		b.Bulk.QueryExecuteThresholdCount = DefaultQueryExecuteThresholdCount
	}
	if b.Bulk.ConcurrentRequest == 0 {
		b.Bulk.ConcurrentRequest = DefaultConcurrentRequest
	}
	if b.Bulk.MaxConcurrentInserts == 0 {
		b.Bulk.MaxConcurrentInserts = DefaultMaxConcurrentInserts
	}
	b.Bulk.MergeCoordination.ApplyDefaults(b.Bulk.QueryExecuteTickerDuration, b.QueryTimeout)

	if b.RetryPolicy.MaxRetries == 0 {
		b.RetryPolicy.MaxRetries = DefaultMaxRetries
	}
	if b.RetryPolicy.MinRetryDelay == 0 {
		b.RetryPolicy.MinRetryDelay = DefaultMinRetryDelay
	}
	if b.RetryPolicy.MaxRetryDelay == 0 {
		b.RetryPolicy.MaxRetryDelay = DefaultMaxRetryDelay
	}
	if b.RetryPolicy.MaxRetryDelay < b.RetryPolicy.MinRetryDelay {
		b.RetryPolicy.MaxRetryDelay = b.RetryPolicy.MinRetryDelay
	}
}

// EffectiveMaxRetries returns the retry count (0 when disabled via -1).
func (r RetryPolicy) EffectiveMaxRetries() int {
	if r.MaxRetries < 0 {
		return 0
	}
	return r.MaxRetries
}

// EffectiveStagingDatasetId returns StagingDatasetId if configured, otherwise DatasetId.
func (b BigQuery) EffectiveStagingDatasetId() string {
	if s := strings.TrimSpace(b.StagingDatasetId); s != "" {
		return s
	}
	return strings.TrimSpace(b.DatasetId)
}

// ParseByteSizeLimit resolves ByteSizeLimit (int, float64, or human-readable string like "10mb") to bytes.
func (b BulkConfiguration) ParseByteSizeLimit() (int, error) {
	if b.ByteSizeLimit == nil {
		return DefaultByteSizeLimit, nil
	}
	switch v := b.ByteSizeLimit.(type) {
	case int:
		return validateByteSize(int64(v))
	case int64:
		return validateByteSize(v)
	case uint64:
		if v > maxByteSizeLimit {
			return 0, fmt.Errorf("byteSizeLimit (%d) cannot exceed %d bytes", v, maxByteSizeLimit)
		}
		return validateByteSize(int64(v))
	case float64:
		if v != float64(int64(v)) {
			return 0, fmt.Errorf("byteSizeLimit must be a whole number of bytes, got %v", v)
		}
		return validateByteSize(int64(v))
	case string:
		n, err := parseByteSizeString(v)
		if err != nil {
			return 0, err
		}
		return validateByteSize(n)
	default:
		return 0, fmt.Errorf("unsupported byteSizeLimit type %T", b.ByteSizeLimit)
	}
}

func validateByteSize(n int64) (int, error) {
	if n <= 0 {
		return 0, fmt.Errorf("byteSizeLimit must be greater than 0, got %d", n)
	}
	if n > maxByteSizeLimit {
		return 0, fmt.Errorf("byteSizeLimit (%d) cannot exceed %d bytes", n, maxByteSizeLimit)
	}
	return int(n), nil
}

func parseByteSizeString(raw string) (int64, error) {
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" {
		return 0, errors.New("byteSizeLimit cannot be empty")
	}
	units := []struct {
		suffix string
		mult   int64
	}{
		{"gib", 1 << 30},
		{"gb", 1 << 30},
		{"mib", 1 << 20},
		{"mb", 1 << 20},
		{"kib", 1 << 10},
		{"kb", 1 << 10},
		{"b", 1},
	}
	mult := int64(1)
	numPart := s
	for _, u := range units {
		if strings.HasSuffix(s, u.suffix) {
			mult = u.mult
			numPart = strings.TrimSpace(strings.TrimSuffix(s, u.suffix))
			break
		}
	}
	n, err := strconv.ParseInt(numPart, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid byteSizeLimit %q: %w", raw, err)
	}
	if n <= 0 {
		return 0, fmt.Errorf("byteSizeLimit must be greater than 0, got %q", raw)
	}
	if n > maxByteSizeLimit/mult {
		return 0, fmt.Errorf("byteSizeLimit %q exceeds maximum %d bytes", raw, maxByteSizeLimit)
	}
	return n * mult, nil
}

func (c *Connector) Validate() error {
	if _, err := NormalizeCheckpointType(c.Dcp.Checkpoint.Type); err != nil {
		return err
	}
	if err := c.BigQuery.Validate(); err != nil {
		return fmt.Errorf("bigquery config validation failed: %w", err)
	}
	return nil
}

func (b *BigQuery) Validate() error {
	if isEmpty(b.ProjectId) {
		return errors.New("projectId is required")
	}
	if !validBQIdentifier.MatchString(b.ProjectId) {
		return fmt.Errorf("invalid projectId %q", b.ProjectId)
	}
	if isEmpty(b.DatasetId) {
		return errors.New("datasetId is required")
	}
	if !validBQIdentifier.MatchString(b.DatasetId) {
		return fmt.Errorf("invalid datasetId %q", b.DatasetId)
	}
	if isEmpty(b.TableId) {
		return errors.New("tableId is required")
	}
	if !validBQIdentifier.MatchString(b.TableId) {
		return fmt.Errorf("invalid tableId %q", b.TableId)
	}
	if !isEmpty(b.StagingDatasetId) && !validBQIdentifier.MatchString(b.StagingDatasetId) {
		return fmt.Errorf("invalid stagingDatasetId %q", b.StagingDatasetId)
	}
	if !isEmpty(b.CredentialsFile) && !isEmpty(b.CredentialsJSON) {
		return errors.New("credentialsFile and credentialsJson cannot both be set")
	}
	return b.ValidateRuntime()
}

// ValidateRuntime validates non-credential BigQuery runtime parameters.
func (b *BigQuery) ValidateRuntime() error {
	if _, err := NormalizeWriteMode(b.WriteMode); err != nil {
		return err
	}
	if b.StagingTableExpiration < 0 {
		return fmt.Errorf("stagingTableExpiration (%s) cannot be negative", b.StagingTableExpiration)
	}
	if b.RequestTimeout < 0 {
		return fmt.Errorf("requestTimeout (%s) cannot be negative", b.RequestTimeout)
	}
	if b.QueryTimeout < 0 {
		return fmt.Errorf("queryTimeout (%s) cannot be negative", b.QueryTimeout)
	}
	if err := b.Bulk.Validate(); err != nil {
		return fmt.Errorf("bulk validation failed: %w", err)
	}
	if err := b.RetryPolicy.Validate(); err != nil {
		return fmt.Errorf("retryPolicy validation failed: %w", err)
	}
	return nil
}

func (b *BulkConfiguration) Validate() error {
	if b.MaxBatchSize < 0 || b.MaxBatchSize > maxBatchSizeLimit {
		return fmt.Errorf("maxBatchSize (%d) must be between 1 and %d", b.MaxBatchSize, maxBatchSizeLimit)
	}
	if b.MaxBufferSize < 0 || b.MaxBufferSize > maxBufferSizeLimit {
		return fmt.Errorf("maxBufferSize (%d) must be between 1 and %d", b.MaxBufferSize, maxBufferSizeLimit)
	}
	if b.ConcurrentRequest < 0 || b.ConcurrentRequest > maxConcurrentRequestLimit {
		return fmt.Errorf("concurrentRequest (%d) must be between 1 and %d", b.ConcurrentRequest, maxConcurrentRequestLimit)
	}
	if b.MaxConcurrentInserts < 0 || b.MaxConcurrentInserts > maxConcurrentRequestLimit {
		return fmt.Errorf("maxConcurrentInserts (%d) must be between 1 and %d", b.MaxConcurrentInserts, maxConcurrentRequestLimit)
	}
	if b.BufferFlushTickerDuration < 0 {
		return fmt.Errorf("bufferFlushTickerDuration (%s) cannot be negative", b.BufferFlushTickerDuration)
	}
	if b.QueryExecuteTickerDuration < 0 {
		return fmt.Errorf("queryExecuteTickerDuration (%s) cannot be negative", b.QueryExecuteTickerDuration)
	}
	if b.QueryExecuteThresholdCount < 0 {
		return fmt.Errorf("queryExecuteThresholdCount (%d) cannot be negative", b.QueryExecuteThresholdCount)
	}
	if b.ByteSizeLimit != nil {
		if _, err := b.ParseByteSizeLimit(); err != nil {
			return err
		}
	}
	if err := b.MergeCoordination.Validate(); err != nil {
		return fmt.Errorf("mergeCoordination validation failed: %w", err)
	}
	return nil
}

// ApplyDefaults fills unset MergeCoordination durations from the parent BigQuery config.
// Set MinInterval to -1 to explicitly disable cluster cooldown while keeping distributed lease serialization.
func (m *MergeCoordination) ApplyDefaults(queryExecuteInterval, queryTimeout time.Duration) {
	if m.MinInterval == 0 {
		m.MinInterval = queryExecuteInterval
	}
	if m.LeaseTTL == 0 {
		m.LeaseTTL = DefaultMergeCoordinationLeaseTTL
	}
	if m.LockWaitTimeout == 0 {
		m.LockWaitTimeout = queryTimeout
	}
	if m.WatchInterval == 0 {
		m.WatchInterval = DefaultMergeCoordinationWatchInterval
	}
}

// EffectiveMinInterval returns the cluster-wide cooldown interval (0 when disabled via -1).
func (m MergeCoordination) EffectiveMinInterval() time.Duration {
	if m.MinInterval < 0 {
		return 0
	}
	return m.MinInterval
}

func (m *MergeCoordination) Validate() error {
	if m.MinInterval < -1 {
		return fmt.Errorf("minInterval (%s) must be >= 0 (or -1 to disable cooldown)", m.MinInterval)
	}
	if m.LeaseTTL < 0 || (m.LeaseTTL > 0 && m.LeaseTTL < MinMergeCoordinationLeaseTTL) || m.LeaseTTL > maxMergeCoordinationLeaseTTL {
		return fmt.Errorf(
			"leaseTTL (%s) must be 0 or between %s and %s",
			m.LeaseTTL,
			MinMergeCoordinationLeaseTTL,
			maxMergeCoordinationLeaseTTL,
		)
	}
	if m.LockWaitTimeout < 0 {
		return fmt.Errorf("lockWaitTimeout (%s) cannot be negative", m.LockWaitTimeout)
	}
	if m.WatchInterval < 0 {
		return fmt.Errorf("watchInterval (%s) cannot be negative", m.WatchInterval)
	}
	return nil
}

func (r *RetryPolicy) Validate() error {
	if r.MaxRetries < -1 || r.MaxRetries > maxRetriesLimit {
		return fmt.Errorf("maxRetries (%d) must be between -1 and %d", r.MaxRetries, maxRetriesLimit)
	}
	if r.MinRetryDelay < 0 {
		return fmt.Errorf("minRetryDelay (%s) cannot be negative", r.MinRetryDelay)
	}
	if r.MaxRetryDelay < 0 {
		return fmt.Errorf("maxRetryDelay (%s) cannot be negative", r.MaxRetryDelay)
	}
	if r.MaxRetryDelay > 0 && r.MinRetryDelay > r.MaxRetryDelay {
		return fmt.Errorf("minRetryDelay (%s) cannot exceed maxRetryDelay (%s)", r.MinRetryDelay, r.MaxRetryDelay)
	}
	return nil
}

func (b BigQuery) redacted() BigQuery {
	cp := b
	if cp.CredentialsJSON != "" {
		cp.CredentialsJSON = redactedValue
	}
	if cp.Endpoint != "" {
		cp.Endpoint = SanitizeCredentialsInText(cp.Endpoint)
	}
	return cp
}

// MarshalJSON marshals BigQuery configuration with sensitive credentials redacted.
func (b BigQuery) MarshalJSON() ([]byte, error) {
	type alias BigQuery
	return json.Marshal(alias(b.redacted()))
}

// String returns a redacted JSON representation of BigQuery configuration.
func (b BigQuery) String() string {
	raw, err := b.MarshalJSON()
	if err != nil {
		return "{}"
	}
	return string(raw)
}

// LogValue implements slog.LogValuer with credentials redacted.
func (b BigQuery) LogValue() slog.Value {
	return slog.StringValue(b.String())
}

// LogValue implements slog.LogValuer with BigQuery and DCP secrets redacted.
func (c Connector) LogValue() slog.Value {
	return slog.GroupValue(
		slog.Any("bigQuery", c.BigQuery),
		slog.String("bucketName", c.Dcp.BucketName),
		slog.String("checkpointType", c.Dcp.Checkpoint.Type),
	)
}

func isEmpty(s string) bool {
	return strings.TrimSpace(s) == ""
}
