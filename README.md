# Go DCP BigQuery

[![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/Trendyol/go-dcp-bq/badge)](https://scorecard.dev/viewer/?uri=github.com/Trendyol/go-dcp-bq) [![Coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/Trendyol/go-dcp-bq/badges/coverage.json)](https://github.com/Trendyol/go-dcp-bq/actions/workflows/build.yml) [![Go Reference](https://pkg.go.dev/badge/github.com/Trendyol/go-dcp-bq.svg)](https://pkg.go.dev/github.com/Trendyol/go-dcp-bq) [![Go Report Card](https://goreportcard.com/badge/github.com/Trendyol/go-dcp-bq)](https://goreportcard.com/report/github.com/Trendyol/go-dcp-bq)

Stream documents from Couchbase DCP to Google BigQuery in near real-time with [go-dcp](https://github.com/Trendyol/go-dcp) (`BatchConsumer`, at-least-once ack-gated checkpoints) and `cloud.google.com/go/bigquery`.

## Features

* **Two write modes (`merge` & `append`)**:
  * `merge` (default): streams rows in parallel into a per-pod temporary staging table with a monotonic `__cb_seq` sequence number (coalescing intra-batch duplicates while allowing hot keys to accumulate across batches without premature merges), atomically deduplicates via `ROW_NUMBER() OVER (PARTITION BY __cb_key ORDER BY __cb_seq DESC)` and `MERGE`s upserts/deletes into the target table on a `crypto/rand`-jittered timer (`queryExecuteTickerDuration`) or row threshold (`queryExecuteThresholdCount`), cleans up the staging table immediately, and only acknowledges DCP offsets after the `MERGE` commits. (Automatically falls back to in-place staging deduplication + direct `MERGE` on endpoints such as `bigquery-emulator` that require single-table `MERGE` sources.)
  * `append`: pipelined concurrent streaming inserts (`concurrentRequest: 4`, `maxConcurrentInserts: 20`) directly into the target table with per-`__cb_key` ordering, FIFO offset acknowledgment, and optional `__operation_type` / `__event_time` audit columns.
* **Flexible document mapping**: `DefaultMapper` (direct field mapping), `mapper.New` (dot-path nested JSON field mapping and JSON array expansion), custom `mapper.Service` via `SetMapper`, or full micro-batch `SetBatchMapper`.
* **Resilient retries & per-row isolation**: context-aware exponential backoff with `crypto/rand` jitter for transient BigQuery API errors (`429`, `408`, `5xx`, network/timeout, and multi-pod DML `concurrent update` serialization conflicts; ambiguous insert errors gated on `insertId` idempotency), partial `PutMultiError` handling, optional `bulk.SinkResponseHandler` (`OnSuccess`/`OnError`), and 15s bounded graceful shutdown.
* **Flexible authentication & hardening**: supports Application Default Credentials (ADC), `credentialsFile`, inline `credentialsJson`, `withoutAuthentication` + custom `endpoint` (for emulators or VPC proxies), backtick-escaped identifiers (including hyphenated project IDs), safe YAML `${ENV_VAR}` scalar expansion, and redacted credential/URL logging.
* **Horizontal scaling & observability**: all `go-dcp` membership strategies (`Couchbase`, `KubernetesHa`, `Kubernetes StatefulSet`, `Static`), OpenTelemetry spans (`bigquery.flush`, `bigquery.insert`, `bigquery.merge`), and 23 BigQuery-sink Prometheus metrics.

## Benchmarks

**31,591** `travel-sample` JSON docs (`1,145 B` avg, `34.5 MiB` total, `_default._default`, `DcpModeFinite`, `mapper.New` projecting `type`/`name`/`country`), Couchbase `8.0.4` → `bigquery-emulator` (`writeMode: "append"`, table recreated between runs, Ryzen 9 7945HX 16 vCPU, `Go 1.26.0`, non-`-race`). All rows are 5-run medians.

| Configuration (`conc` / `maxConcurrentInserts` / `buffer` / `batch`) | Time | Throughput | Speedup vs. Sequential |
|:---|:---:|:---:|:---:|
| Sequential (`c1` / `ci1` / `500` / `500`) | 7.01s | 4,506 /s | 1.00× |
| **Default (`c4` / `ci20` / `5000` / `500`)** | **3.91s** | **8,074 /s** | **1.79×** |
| Tuned (`c8` / `ci20` / `5000` / `1000`) | **2.69s** | **11,753 /s** | **2.61×** |

> Parallel chunk inserts and pipelined streaming batches scale throughput **2.61×** against a single-node SQLite-backed `bigquery-emulator` while preserving strict per-key ordering and ack-after-write durability. (Note: `v0.1.0` did not support custom endpoints or `withoutAuthentication` and could not be benchmarked unmodified against the emulator.)

## Quick Start

Create a target BigQuery table containing a `STRING` `__cb_key` column (required for `merge` mode; optional for `append` mode) alongside your mapped columns:

```go
package main

import (
	dcpbq "github.com/Trendyol/go-dcp-bq"
)

func main() {
	c, err := dcpbq.NewConnectorBuilder("config.yml").Build()
	if err != nil {
		panic(err)
	}
	defer c.Close()
	c.Start()
}
```

Examples: [Default Mapper](example/default-mapper/main.go) · [Simple Field Mapper](example/simple-mapper/main.go) · [Custom Mapper](example/custom-mapper/main.go)

**Builder options:** `SetMapper` · `SetBatchMapper` · `SetBigqueryAPIVersion` · `SetSinkResponseHandler` · `SetBigQueryClient` · `SetMetadata` / `SetMetadataFunc` · `SetLogger` · `SetMetricCollectors` (plus `connector.GetBulk()`, `connector.GetBigQueryClient()`, and `connector.GetDcpClient()`).

> Implement `bulk.SinkResponseHandler` (`OnSuccess`, `OnError`, optional `OnInit`/`Close`) to isolate per-row `bigquery.PutMultiError` failures without aborting valid rows in the same batch (panic inside `OnError` to abort without acking).

## Configuration

See [go-dcp configuration](https://github.com/Trendyol/go-dcp#configuration) for DCP settings. YAML files support `${ENV_VAR}` scalar expansion. Checkpointing uses `go-dcp`'s default `checkpoint.type: "auto"` (`checkpoint.interval: 60s`) gated on `batch.Ack()`; set `checkpoint.type: "manual"` to commit synchronously after every flushed/merged batch. Unset `dcp.config.priority` defaults to `"high"`.

### BigQuery (`bigQuery.*`)

| Key | Type | Default | Description |
|:---|:---|:---|:---|
| `projectId` / `datasetId` / `tableId` | string | required | Target Google Cloud project, BigQuery dataset, and table identifiers. |
| `stagingDatasetId` | string | `datasetId` | Optional dataset for temporary staging tables in `merge` mode. |
| `stagingTableExpiration` | duration | `48h` | Expiration safety TTL on temporary staging tables (also deleted immediately after `MERGE`). |
| `writeMode` | string | `merge` | `"merge"` (staging table + atomic `MERGE` upserts/deletes) or `"append"` (direct pipelined streaming inserts). |
| `credentialsFile` / `credentialsJson` | string | ADC | Optional service account JSON file path or inline JSON (redacted in logs); falls back to ADC when omitted. |
| `withoutAuthentication` / `endpoint` | bool / string | `false` / `""` | Disable GCP auth and/or override the BigQuery API endpoint (for emulators or proxies). |
| `location` | string | `""` | Optional BigQuery geographic location for query jobs (e.g. `US`, `EU`). |
| `disableInsertId` | bool | `false` | Omit BigQuery streaming `insertId` (higher quota; disables retry on ambiguous network/timeout insert errors). |
| `ignoreUnknownValues` / `skipInvalidRows` | bool | `false` | Forwarded to `bigquery.Inserter` for streaming inserts. |
| `requestTimeout` / `queryTimeout` | duration | `30s` / `5m` | Per-RPC streaming insert timeout and `MERGE` query job timeout. |
| `bulk.maxBufferSize` / `bulk.byteSizeLimit` | int / int\|string | `5000` / `10mb` | Max items (`1..1,000,000`) and estimated bytes (up to `1 GiB`) per DCP micro-batch. |
| `bulk.bufferFlushTickerDuration` | duration | `5s` | Max wait before flushing a partial micro-batch. |
| `bulk.maxBatchSize` | int | `500` | Max rows per BigQuery `Inserter().Put` RPC chunk (`1..100,000`). |
| `bulk.maxConcurrentInserts` | int | `20` | Max parallel chunk insert RPCs per batch (`1..256`). |
| `bulk.concurrentRequest` | int | `4` | Max pipelined batch flushes in flight in `append` mode (`1..256`; `1` = synchronous). |
| `bulk.queryExecuteTickerDuration` | duration | `30s` | Periodic `MERGE` interval in `merge` mode (jittered `±20%` per pod to avoid multi-pod lockstep). |
| `bulk.queryExecuteThresholdCount` | int | `50000` | Staged row count threshold triggering an immediate `MERGE` in `merge` mode. |
| `retryPolicy` | object | `3` / `200ms` / `5s` | `maxRetries` (`-1` disables; max `100`), `minRetryDelay`, and `maxRetryDelay` (exponential backoff with `crypto/rand` jitter). |

> **Multi-pod scaling note:** With `couchbase` / `kubernetesHa` / `kubernetes` membership, pods own disjoint vBuckets and stage into isolated `<tableId>_tmp_<uuid>` tables, holding at most one `MERGE` in flight per pod. BigQuery runs up to 2 standalone `MERGE` jobs concurrently per target table (1 with fine-grained DML enabled) and queues up to 20 additional pending `MERGE` jobs; `concurrent update` conflicts are retried automatically. When running `N` pods against a single target table in `merge` mode, scale `queryExecuteTickerDuration` up proportionally (e.g. `1m–5m`) and keep `queryExecuteThresholdCount` large (`50000+`) to favor fewer, larger merges.

## Metrics

All `go-dcp` metrics ([reference](https://github.com/Trendyol/go-dcp#exposed-metrics)) and `prometheus.DefaultGatherer` are exposed automatically on `/metrics` alongside 23 BigQuery-sink metrics (`cbgo_bigquery_connector_*`):

<details>
<summary>Show all 23 connector metrics</summary>

| Metric | Type | Labels | Description |
|:---|:---|:---|:---|
| `cbgo_bigquery_connector_latency_ms_current` | Gauge | — | Latest event-to-completion latency (ms). |
| `cbgo_bigquery_connector_bulk_request_process_latency_ms_current` | Gauge | — | Latest batch flush duration (ms). |
| `cbgo_bigquery_connector_bulk_request_size_current` | Gauge | — | Rows in the latest batch flushed to BigQuery. |
| `cbgo_bigquery_connector_bulk_request_byte_size_current` | Gauge | — | Estimated payload bytes in the latest batch. |
| `cbgo_bigquery_connector_batch_flushes_total` | Counter | `status` | Completed batch flushes (`success`, `error`). |
| `cbgo_bigquery_connector_batch_duration_seconds` | Histogram | — | Batch flush duration (s). |
| `cbgo_bigquery_connector_batch_size` | Histogram | — | Batch row count distribution. |
| `cbgo_bigquery_connector_batch_bytes` | Histogram | — | Estimated batch payload size distribution (bytes). |
| `cbgo_bigquery_connector_rows_inserted_total` | Counter | `status` | Rows streamed to BigQuery (`success`, `error`). |
| `cbgo_bigquery_connector_insert_duration_seconds` | Histogram | — | Individual BigQuery streaming Insert RPC duration (s). |
| `cbgo_bigquery_connector_merge_queries_total` | Counter | `status` | Staging-to-target `MERGE` queries executed (`success`, `error`). |
| `cbgo_bigquery_connector_merge_duration_seconds` | Histogram | — | `MERGE` query execution duration (s). |
| `cbgo_bigquery_connector_retried_operations_total` | Counter | — | Transient BigQuery insert and merge retries. |
| `cbgo_bigquery_connector_errors_total` | Counter | `class` | Errors by class (`rate_limit`, `timeout`, `unavailable`, `conflict`, `invalid`, `auth`, `other`). |
| `cbgo_bigquery_connector_mapper_duration_seconds` | Histogram | — | Micro-batch mapper execution duration (s). |
| `cbgo_bigquery_connector_skipped_events_total` | Counter | — | DCP events mapped to zero BigQuery rows. |
| `cbgo_bigquery_connector_staged_rows_current` | Gauge | — | Current rows staged in the temporary table awaiting `MERGE`. |
| `cbgo_bigquery_connector_in_flight_batches` | Gauge | — | Current pipelined `append` batches in flight. |
| `cbgo_bigquery_connector_in_flight_requests` | Gauge | — | Current concurrent BigQuery RPCs in flight. |
| `cbgo_bigquery_connector_pending_acks` | Gauge | — | Current FIFO DCP ack queue depth. |
| `cbgo_bigquery_connector_slot_waits_total` | Counter | — | Pipeline waits for a free batch slot or pending ack capacity. |
| `cbgo_bigquery_connector_key_conflict_waits_total` | Counter | — | Pipeline waits on an in-flight key conflict. |
| `cbgo_bigquery_connector_sink_handler_errors_total` | Counter | — | Row errors routed to `SinkResponseHandler.OnError`. |

</details>

## Development

```bash
make test              # Unit tests with -race
make lint              # golangci-lint v2.15.0 (root + test/integration)
make build-examples    # Build all 3 example modules
make compose           # Start Couchbase 8.0.4 + BigQuery Emulator
make test-integration  # Live E2E tests with -race
make compose-down      # Stop and remove containers/volumes
```

## Contributing · Security · License

See [CONTRIBUTING.md](CONTRIBUTING.md) and [SECURITY.md](SECURITY.md). Released under the MIT License.
