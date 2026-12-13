package bulk

import (
	"math"
	"sync"
	"sync/atomic"

	_bq "github.com/Trendyol/go-dcp-bq/bigquery"
)

var (
	// DurationHistogramBuckets defines Prometheus latency buckets in seconds for BigQuery inserts/merges.
	DurationHistogramBuckets = []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60}
	// BatchSizeHistogramBuckets defines Prometheus buckets for BigQuery batch row counts.
	BatchSizeHistogramBuckets = []float64{1, 10, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 25000}
	// BatchBytesHistogramBuckets defines Prometheus buckets for estimated BigQuery batch byte sizes.
	BatchBytesHistogramBuckets = []float64{1024, 4096, 16384, 65536, 262144, 1048576, 4194304, 16777216, 67108864}
)

type fixedHistogram struct {
	bounds []float64
	counts []atomic.Uint64
	sum    atomic.Uint64 // math.Float64bits
	count  atomic.Uint64
	sumMu  sync.Mutex
}

func newFixedHistogram(bounds []float64) fixedHistogram {
	return fixedHistogram{
		bounds: bounds,
		counts: make([]atomic.Uint64, len(bounds)),
	}
}

func (h *fixedHistogram) observe(v float64) {
	if math.IsNaN(v) || v < 0 {
		v = 0
	}
	for i, b := range h.bounds {
		if v <= b {
			h.counts[i].Add(1)
		}
	}
	h.count.Add(1)
	h.sumMu.Lock()
	cur := math.Float64frombits(h.sum.Load())
	h.sum.Store(math.Float64bits(cur + v))
	h.sumMu.Unlock()
}

func (h *fixedHistogram) snapshot() _bq.HistogramSnapshot {
	buckets := make(map[float64]uint64, len(h.bounds))
	for i, b := range h.bounds {
		buckets[b] = h.counts[i].Load()
	}
	return _bq.HistogramSnapshot{
		Buckets: buckets,
		Count:   h.count.Load(),
		Sum:     math.Float64frombits(h.sum.Load()),
	}
}

func emptyHistogramSnapshot(bounds []float64) _bq.HistogramSnapshot {
	buckets := make(map[float64]uint64, len(bounds))
	for _, b := range bounds {
		buckets[b] = 0
	}
	return _bq.HistogramSnapshot{Buckets: buckets}
}

type bulkMetrics struct {
	batchDuration  fixedHistogram
	batchSize      fixedHistogram
	batchBytes     fixedHistogram
	insertDuration fixedHistogram
	mergeDuration  fixedHistogram
	mapperDuration fixedHistogram

	processLatencyMs            atomic.Int64
	bulkRequestProcessLatencyMs atomic.Int64
	bulkRequestSize             atomic.Int64
	bulkRequestByteSize         atomic.Int64

	batchFlushesSuccess    atomic.Uint64
	batchFlushesError      atomic.Uint64
	rowsInsertedSuccess    atomic.Uint64
	rowsInsertedError      atomic.Uint64
	mergeQueriesSuccess    atomic.Uint64
	mergeQueriesError      atomic.Uint64
	retriedOperationsTotal atomic.Uint64
	skippedEventsTotal     atomic.Uint64
	stagedRowsCurrent      atomic.Int64
	pendingAcksCurrent     atomic.Int64
	inFlightRequests       atomic.Int64
	sinkHandlerErrorsTotal atomic.Uint64

	errRateLimit   atomic.Uint64
	errTimeout     atomic.Uint64
	errUnavailable atomic.Uint64
	errConflict    atomic.Uint64
	errInvalid     atomic.Uint64
	errAuth        atomic.Uint64
	errOther       atomic.Uint64
}

func newBulkMetrics() *bulkMetrics {
	return &bulkMetrics{
		batchDuration:  newFixedHistogram(DurationHistogramBuckets),
		batchSize:      newFixedHistogram(BatchSizeHistogramBuckets),
		batchBytes:     newFixedHistogram(BatchBytesHistogramBuckets),
		insertDuration: newFixedHistogram(DurationHistogramBuckets),
		mergeDuration:  newFixedHistogram(DurationHistogramBuckets),
		mapperDuration: newFixedHistogram(DurationHistogramBuckets),
	}
}

func (m *bulkMetrics) recordErrorClass(class string) {
	if m == nil {
		return
	}
	switch class {
	case errClassRateLimit:
		m.errRateLimit.Add(1)
	case errClassTimeout:
		m.errTimeout.Add(1)
	case errClassUnavailable:
		m.errUnavailable.Add(1)
	case errClassConflict:
		m.errConflict.Add(1)
	case errClassInvalid:
		m.errInvalid.Add(1)
	case errClassAuth:
		m.errAuth.Add(1)
	default:
		m.errOther.Add(1)
	}
}
