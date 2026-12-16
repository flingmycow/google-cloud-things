# BigQuery Storage Write API — Python + PyArrow Examples

Practical, end-to-end Python examples for ingesting high-volume data into BigQuery using the **BigQuery Storage Write API** with **PyArrow** (no Protobuf compilation required).

Covers all three stream types (**Default**, **Committed**, **Pending**), multithreaded async pipelining, common performance anti-patterns, and `INFORMATION_SCHEMA` monitoring.

---

## Examples Overview

| File | Stream Type | Semantics | Pattern & When to Use |
| :--- | :--- | :--- | :--- |
| [`default_stream_single_client.py`](./default_stream_single_client.py) | **Default** (`_default`) | At-least-once | **Start here.** Single-threaded baseline using a persistent `AppendRowsStream`, schema sent once via `request_template`, and basic reconnect handling. |
| [`default_stream_multiple.py`](./default_stream_multiple.py) | **Default** (`_default`) | At-least-once | **High-throughput production pattern.** 20 worker threads sharing one `BigQueryWriteClient`, one `AppendRowsStream` per thread, and async pipelining (`MAX_INFLIGHT=20`). Reached **~148 MB/s** (~11.5 GB in 77.5s) in Cloud Shell. |
| [`default_stream_multiple_client_notopt.py`](./default_stream_multiple_client_notopt.py) | **Default** (`_default`) | At-least-once | **Anti-pattern benchmark.** Intentionally creates a new client & stream per batch and blocks synchronously. Compare against `default_stream_multiple.py` to see why connection reuse matters. |
| [`committed_stream_exactly_once.py`](./committed_stream_exactly_once.py) | **Committed** | **Exactly-once** | Multithreaded streaming where rows are **visible immediately** upon append. Uses explicit per-stream `offset` tracking and `finalize_write_stream()`. Auto-creates the target table. |
| [`pending_stream_exactly_once.py`](./pending_stream_exactly_once.py) | **Pending** | **Exactly-once (Atomic)** | Multithreaded batch loading where rows stay hidden until all workers succeed and `batch_commit_write_streams()` commits them **atomically** (all-or-nothing). Auto-creates the target table. |
| [`information_schema_query.sql`](./information_schema_query.sql) | — | — | Monitoring query against `INFORMATION_SCHEMA.WRITE_API_TIMELINE` to inspect throughput (GB), request counts, stream types, and errors. |

---

## Choosing a Stream Type

- **Default (`_default`)**: Simplest and lowest overhead for continuous high-throughput ingestion when occasional duplicates on retry are acceptable (or deduplicated downstream).
- **Committed**: Use when you need **immediate visibility** *and* **exactly-once** guarantees via stream offsets.
- **Pending**: Use for **batch / ETL loads** where downstream readers should never see partial data — all streams commit together in a single atomic operation.

---

## Key Performance Takeaways

Why `default_stream_multiple.py` is dramatically faster than naive implementations (like `default_stream_multiple_client_notopt.py`):

| Optimization | Recommended Pattern | Anti-Pattern to Avoid |
| :--- | :--- | :--- |
| **Client Lifecycle** | Create **one** `BigQueryWriteClient` and share it across threads. | Creating a new client per batch (pays TCP/TLS/Auth handshake every time). |
| **Stream Lifecycle** | Open **one persistent `AppendRowsStream` per thread** (not thread-safe to share). | Opening and closing a stream for every batch (turns streaming gRPC into unary RPC). |
| **Schema Overhead** | Send the PyArrow schema **once** in `request_template`. | Re-serializing and sending the schema with every `AppendRowsRequest`. |
| **Pipelining** | Keep up to `MAX_INFLIGHT` (e.g., 20) unacknowledged futures in a `deque` to hide network RTT. | Calling `future.result()` immediately after every `send()` (blocks on every round trip). |
| **Concurrency** | **15–25 worker threads** is a practical sweet spot before saturating VM network/CPU. | Spawning hundreds of streams (excessive connection overhead / quota pressure). |

---

## Quickstart

### 1. Prerequisites

- Python 3.10+
- A Google Cloud project with the **BigQuery API** and **BigQuery Storage API** enabled
- Authenticated Application Default Credentials (ADC) with `roles/bigquery.dataEditor` (and `roles/bigquery.jobUser` for monitoring queries)

```bash
gcloud auth application-default login
```

### 2. Install Dependencies

```bash
pip install -r requirements.txt
```

### 3. Configure & Run

Export your target project and dataset (note: `default_stream_*.py` expect the target table to exist; `committed_stream_exactly_once.py` and `pending_stream_exactly_once.py` create it automatically):

```bash
export GCP_PROJECT_ID="your-project-id"
export BQ_DATASET_ID="your_dataset"

# Baseline single-stream default write
python default_stream_single_client.py

# High-throughput multithreaded default write
python default_stream_multiple.py

# Exactly-once streaming (immediate visibility)
python committed_stream_exactly_once.py

# Exactly-once atomic batch load
python pending_stream_exactly_once.py
```

---

## Monitoring & Debugging

Run [`information_schema_query.sql`](./information_schema_query.sql) in BigQuery (updating the project ID and region) to track ingestion volume, stream types, and error codes in 1-minute windows:

```sql
SELECT
  start_timestamp,
  project_id,
  dataset_id,
  table_id,
  stream_type,
  error_code,
  total_requests,
  total_rows,
  ROUND(total_input_bytes / (1024 * 1024 * 1024), 3) AS total_input_gb
FROM
  `YOUR_PROJECT_ID`.`region-us`.`INFORMATION_SCHEMA.WRITE_API_TIMELINE`
ORDER BY
  start_timestamp DESC;
```
