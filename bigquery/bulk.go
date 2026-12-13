package bigquery

import (
	"time"

	"github.com/Trendyol/go-dcp/models"
)

// HistogramSnapshot holds an immutable point-in-time snapshot of a fixed-bucket histogram.
type HistogramSnapshot struct {
	Buckets map[float64]uint64
	Sum     float64
	Count   uint64
}

// MetricsSnapshot is an immutable snapshot of all BigQuery connector metrics.
type MetricsSnapshot struct {
	ProcessLatencyMs            int64
	BulkRequestProcessLatencyMs int64
	BulkRequestSize             int64
	BulkRequestByteSize         int64

	BatchFlushesSuccess uint64
	BatchFlushesError   uint64

	BatchDuration  HistogramSnapshot
	BatchSize      HistogramSnapshot
	BatchBytes     HistogramSnapshot
	InsertDuration HistogramSnapshot
	MergeDuration  HistogramSnapshot
	MapperDuration HistogramSnapshot

	RowsInsertedSuccess uint64
	RowsInsertedError   uint64

	MergeQueriesSuccess uint64
	MergeQueriesError   uint64

	RetriedOperationsTotal uint64
	ErrorsByClass          map[string]uint64
	SkippedEventsTotal     uint64
	StagedRowsCurrent      int64
	InFlightBatches        int64
	InFlightRequests       int64
	PendingAcks            int64
	SlotWaitsTotal         uint64
	KeyConflictWaitsTotal  uint64
	SinkHandlerErrorsTotal uint64
}

type Bulk interface {
	StartBulk()
	AddActions(ctx *models.ListenerContext, eventTime time.Time, actions []Row) error
	GetMetric() *Metric
	SnapshotMetrics() MetricsSnapshot
	Drain()
	FlushPendingCommit()
	PrepareStartRebalancing()
	PrepareEndRebalancing()
	Close() error
}
