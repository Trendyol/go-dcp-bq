package dcpbq

import _bq "github.com/Trendyol/go-dcp-bq/bigquery"

// DcpEventHandler coordinates synchronous BigQuery batch draining, staging MERGE flushes,
// and checkpoint commits across Couchbase DCP rebalance and stream lifecycle transitions.
type DcpEventHandler struct {
	bulk     _bq.Bulk
	isFinite bool
}

func (h *DcpEventHandler) BeforeRebalanceStart() {
	if h == nil || h.bulk == nil {
		return
	}
	h.bulk.Drain()
	h.bulk.FlushPendingCommit()
}

func (h *DcpEventHandler) AfterRebalanceStart() {
}

func (h *DcpEventHandler) BeforeRebalanceEnd() {
	if h == nil || h.bulk == nil {
		return
	}
	h.bulk.Drain()
	h.bulk.FlushPendingCommit()
}

func (h *DcpEventHandler) AfterRebalanceEnd() {
}

func (h *DcpEventHandler) BeforeStreamStart() {
	if h == nil || h.bulk == nil {
		return
	}
	h.bulk.PrepareEndRebalancing()
}

func (h *DcpEventHandler) AfterStreamStart() {
}

func (h *DcpEventHandler) BeforeStreamStop() {
	if h == nil || h.bulk == nil {
		return
	}
	h.bulk.Drain()
	h.bulk.FlushPendingCommit()
	if !h.isFinite {
		h.bulk.PrepareStartRebalancing()
	}
}

func (h *DcpEventHandler) AfterStreamStop() {
}
