package bulk

import (
	_bq "github.com/Trendyol/go-dcp-bq/bigquery"
	"github.com/Trendyol/go-dcp-bq/config"
)

// SinkResponseContext describes the outcome of a single BigQuery row insert.
type SinkResponseContext struct {
	Table string
	Row   _bq.Row
	Err   error
}

// SinkResponseHandlerInitContext provides connector configuration during handler initialization.
type SinkResponseHandlerInitContext struct {
	Config *config.Connector
}

// SinkResponseHandler receives per-row success and failure callbacks so applications can
// isolate per-row BigQuery streaming errors (PutMultiError) without aborting valid rows
// in the same batch. Panic inside OnError to abort without acking.
type SinkResponseHandler interface {
	OnSuccess(ctx *SinkResponseContext)
	OnError(ctx *SinkResponseContext)
}

// SinkResponseHandlerInit is an optional interface implemented by handlers needing initialization.
type SinkResponseHandlerInit interface {
	OnInit(ctx *SinkResponseHandlerInitContext)
}

// SinkResponseHandlerCloser is an optional interface implemented by handlers holding resources.
type SinkResponseHandlerCloser interface {
	Close()
}
