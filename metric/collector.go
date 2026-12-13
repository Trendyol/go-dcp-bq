package metric

import (
	_bq "github.com/Trendyol/go-dcp-bq/bigquery"
	"github.com/Trendyol/go-dcp/helpers"
	"github.com/prometheus/client_golang/prometheus"
)

const labelStatus = "status"

// Collector exports BigQuery connector Prometheus metrics without duplicating go-dcp metrics.
type Collector struct {
	bulk _bq.Bulk

	// Legacy gauges preserved for backward compatibility.
	processLatency            *prometheus.Desc
	bulkRequestProcessLatency *prometheus.Desc

	// Extended BigQuery sink metrics.
	bulkRequestSize        *prometheus.Desc
	bulkRequestByteSize    *prometheus.Desc
	batchFlushesTotal      *prometheus.Desc
	batchDuration          *prometheus.Desc
	batchSize              *prometheus.Desc
	batchBytes             *prometheus.Desc
	rowsInsertedTotal      *prometheus.Desc
	insertDuration         *prometheus.Desc
	mergeQueriesTotal      *prometheus.Desc
	mergeDuration          *prometheus.Desc
	retriedOperationsTotal *prometheus.Desc
	errorsTotal            *prometheus.Desc
	mapperDuration         *prometheus.Desc
	skippedEventsTotal     *prometheus.Desc
	stagedRowsCurrent      *prometheus.Desc
	inFlightBatches        *prometheus.Desc
	inFlightRequests       *prometheus.Desc
	pendingAcks            *prometheus.Desc
	slotWaitsTotal         *prometheus.Desc
	keyConflictWaitsTotal  *prometheus.Desc
	sinkHandlerErrors      *prometheus.Desc
}

func desc(name, help string, labels []string) *prometheus.Desc {
	return prometheus.NewDesc(
		prometheus.BuildFQName(helpers.Name, "bigquery_connector", name),
		help,
		labels,
		nil,
	)
}

func NewMetricCollector(bulk _bq.Bulk) *Collector {
	return &Collector{
		bulk: bulk,

		processLatency: prometheus.NewDesc(
			prometheus.BuildFQName(helpers.Name, "bigquery_connector_latency_ms", "current"),
			"BigQuery connector latency ms",
			nil,
			nil,
		),
		bulkRequestProcessLatency: prometheus.NewDesc(
			prometheus.BuildFQName(helpers.Name, "bigquery_connector_bulk_request_process_latency_ms", "current"),
			"BigQuery connector bulk request process latency ms",
			nil,
			nil,
		),

		bulkRequestSize: desc("bulk_request_size_current",
			"Number of rows in the latest BigQuery batch flush.", nil),
		bulkRequestByteSize: desc("bulk_request_byte_size_current",
			"Estimated payload bytes in the latest BigQuery batch flush.", nil),
		batchFlushesTotal: desc("batch_flushes_total",
			"Total number of BigQuery batch flushes by status.", []string{labelStatus}),
		batchDuration: desc("batch_duration_seconds",
			"Duration of BigQuery batch flushes in seconds.", nil),
		batchSize: desc("batch_size",
			"Distribution of BigQuery batch sizes in rows.", nil),
		batchBytes: desc("batch_bytes",
			"Distribution of estimated BigQuery batch payload bytes.", nil),
		rowsInsertedTotal: desc("rows_inserted_total",
			"Total number of rows streamed to BigQuery by status.", []string{labelStatus}),
		insertDuration: desc("insert_duration_seconds",
			"Duration of individual BigQuery streaming Insert RPCs in seconds.", nil),
		mergeQueriesTotal: desc("merge_queries_total",
			"Total number of BigQuery staging-to-target MERGE queries executed by status.", []string{labelStatus}),
		mergeDuration: desc("merge_duration_seconds",
			"Duration of BigQuery MERGE query executions in seconds.", nil),
		retriedOperationsTotal: desc("retried_operations_total",
			"Total number of transient BigQuery insert and merge retries.", nil),
		errorsTotal: desc("errors_total",
			"Total number of BigQuery errors by error class.", []string{"class"}),
		mapperDuration: desc("mapper_duration_seconds",
			"Duration spent mapping DCP events into BigQuery rows in seconds.", nil),
		skippedEventsTotal: desc("skipped_events_total",
			"Total number of DCP events mapped to zero BigQuery rows.", nil),
		stagedRowsCurrent: desc("staged_rows_current",
			"Current number of rows staged in the temporary table awaiting MERGE.", nil),
		inFlightBatches: desc("in_flight_batches",
			"Current number of pipelined BigQuery append batches in flight.", nil),
		inFlightRequests: desc("in_flight_requests",
			"Current number of concurrent BigQuery RPCs in flight.", nil),
		pendingAcks: desc("pending_acks",
			"Current number of batches awaiting FIFO DCP ack.", nil),
		slotWaitsTotal: desc("slot_waits_total",
			"Total number of times batch submission waited for a free pipeline slot or pending ack capacity.", nil),
		keyConflictWaitsTotal: desc("key_conflict_waits_total",
			"Total number of times batch submission waited on an in-flight key conflict.", nil),
		sinkHandlerErrors: desc("sink_handler_errors_total",
			"Total number of row errors routed to SinkResponseHandler.OnError.", nil),
	}
}

func (c *Collector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.processLatency
	ch <- c.bulkRequestProcessLatency
	ch <- c.bulkRequestSize
	ch <- c.bulkRequestByteSize
	ch <- c.batchFlushesTotal
	ch <- c.batchDuration
	ch <- c.batchSize
	ch <- c.batchBytes
	ch <- c.rowsInsertedTotal
	ch <- c.insertDuration
	ch <- c.mergeQueriesTotal
	ch <- c.mergeDuration
	ch <- c.retriedOperationsTotal
	ch <- c.errorsTotal
	ch <- c.mapperDuration
	ch <- c.skippedEventsTotal
	ch <- c.stagedRowsCurrent
	ch <- c.inFlightBatches
	ch <- c.inFlightRequests
	ch <- c.pendingAcks
	ch <- c.slotWaitsTotal
	ch <- c.keyConflictWaitsTotal
	ch <- c.sinkHandlerErrors
}

func (c *Collector) Collect(ch chan<- prometheus.Metric) {
	var snap _bq.MetricsSnapshot
	if c.bulk != nil {
		snap = c.bulk.SnapshotMetrics()
	}

	ch <- prometheus.MustNewConstMetric(c.processLatency, prometheus.GaugeValue, float64(snap.ProcessLatencyMs))
	ch <- prometheus.MustNewConstMetric(c.bulkRequestProcessLatency, prometheus.GaugeValue, float64(snap.BulkRequestProcessLatencyMs))
	ch <- prometheus.MustNewConstMetric(c.bulkRequestSize, prometheus.GaugeValue, float64(snap.BulkRequestSize))
	ch <- prometheus.MustNewConstMetric(c.bulkRequestByteSize, prometheus.GaugeValue, float64(snap.BulkRequestByteSize))

	ch <- prometheus.MustNewConstMetric(c.batchFlushesTotal, prometheus.CounterValue, float64(snap.BatchFlushesSuccess), "success")
	ch <- prometheus.MustNewConstMetric(c.batchFlushesTotal, prometheus.CounterValue, float64(snap.BatchFlushesError), "error")

	emitHistogram := func(d *prometheus.Desc, h _bq.HistogramSnapshot) {
		ch <- prometheus.MustNewConstHistogram(d, h.Count, h.Sum, h.Buckets)
	}
	emitHistogram(c.batchDuration, snap.BatchDuration)
	emitHistogram(c.batchSize, snap.BatchSize)
	emitHistogram(c.batchBytes, snap.BatchBytes)
	emitHistogram(c.insertDuration, snap.InsertDuration)
	emitHistogram(c.mergeDuration, snap.MergeDuration)
	emitHistogram(c.mapperDuration, snap.MapperDuration)

	ch <- prometheus.MustNewConstMetric(c.rowsInsertedTotal, prometheus.CounterValue, float64(snap.RowsInsertedSuccess), "success")
	ch <- prometheus.MustNewConstMetric(c.rowsInsertedTotal, prometheus.CounterValue, float64(snap.RowsInsertedError), "error")

	ch <- prometheus.MustNewConstMetric(c.mergeQueriesTotal, prometheus.CounterValue, float64(snap.MergeQueriesSuccess), "success")
	ch <- prometheus.MustNewConstMetric(c.mergeQueriesTotal, prometheus.CounterValue, float64(snap.MergeQueriesError), "error")

	ch <- prometheus.MustNewConstMetric(c.retriedOperationsTotal, prometheus.CounterValue, float64(snap.RetriedOperationsTotal))
	for _, class := range []string{"rate_limit", "timeout", "unavailable", "conflict", "invalid", "auth", "other"} {
		ch <- prometheus.MustNewConstMetric(c.errorsTotal, prometheus.CounterValue, float64(snap.ErrorsByClass[class]), class)
	}

	ch <- prometheus.MustNewConstMetric(c.skippedEventsTotal, prometheus.CounterValue, float64(snap.SkippedEventsTotal))
	ch <- prometheus.MustNewConstMetric(c.stagedRowsCurrent, prometheus.GaugeValue, float64(snap.StagedRowsCurrent))
	ch <- prometheus.MustNewConstMetric(c.inFlightBatches, prometheus.GaugeValue, float64(snap.InFlightBatches))
	ch <- prometheus.MustNewConstMetric(c.inFlightRequests, prometheus.GaugeValue, float64(snap.InFlightRequests))
	ch <- prometheus.MustNewConstMetric(c.pendingAcks, prometheus.GaugeValue, float64(snap.PendingAcks))
	ch <- prometheus.MustNewConstMetric(c.slotWaitsTotal, prometheus.CounterValue, float64(snap.SlotWaitsTotal))
	ch <- prometheus.MustNewConstMetric(c.keyConflictWaitsTotal, prometheus.CounterValue, float64(snap.KeyConflictWaitsTotal))
	ch <- prometheus.MustNewConstMetric(c.sinkHandlerErrors, prometheus.CounterValue, float64(snap.SinkHandlerErrorsTotal))
}
