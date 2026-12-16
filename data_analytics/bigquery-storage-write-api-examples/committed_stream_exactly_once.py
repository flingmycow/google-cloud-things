import logging
import os
import uuid
import time
import random
import datetime
from typing import List

import pyarrow as pa
from google.cloud import bigquery_storage_v1
from google.cloud.bigquery_storage_v1 import types as gapic_types
from google.cloud.bigquery_storage_v1.writer import AppendRowsStream
from google.api_core import exceptions as core_exceptions

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

def get_or_create_table(client, project_id: str, dataset_id: str, table_id: str):
    """Creates the exact table schema we need if it doesn't already exist."""
    from google.cloud import bigquery
    bq_client = bigquery.Client(project=project_id)
    table_ref = f"{project_id}.{dataset_id}.{table_id}"
    
    schema = [
        bigquery.SchemaField("customer_id", "STRING"),
        bigquery.SchemaField("transaction_amount", "FLOAT"),
        bigquery.SchemaField("created_at", "TIMESTAMP"),
        bigquery.SchemaField("item_type", "STRING"),
        # New 4 columns for a total of 8
        bigquery.SchemaField("is_active", "BOOLEAN"),
        bigquery.SchemaField("loyalty_points", "INTEGER"),
        bigquery.SchemaField("region", "STRING"),
        bigquery.SchemaField("session_duration_sec", "FLOAT"),
    ]
    
    # We use bigquery standard client just for table DDL operations
    table = bigquery.Table(table_ref, schema=schema)
    try:
        bq_client.get_table(table)
        logging.info(f"Table {table_ref} already exists.")
    except core_exceptions.NotFound:
        logging.info(f"Table {table_ref} not found. Creating...")
        bq_client.create_table(table)
        logging.info(f"Table {table_ref} created successfully.")
        # Brief pause to let table creation propagate
        time.sleep(3)


import pyarrow.compute as pc

def generate_batch(rows: int) -> pa.Table:
    """Generates a PyArrow Table with dummy data using PyArrow compute functions for speed."""
    # 1. customer_ids: just use a static string with row indices for speed instead of uuid4() per row
    base_uuid = str(uuid.uuid4())[:-8] 
    customer_ids = pa.array([f"{base_uuid}{i:08x}" for i in range(rows)])
    
    # 2. transaction_amounts: fast random via python random, but pyarrow doesn't have a direct random generator
    # So we use a hybrid approach or just repeating arrays if absolute performance is needed.
    # For 50k rows, python list comprehension is actually okay, but let's try to be as fast as possible.
    transaction_amounts = pa.array([random.uniform(10.0, 500.0) for _ in range(rows)])
    
    # 3. created_ats
    current_time_us = int(datetime.datetime.now(datetime.timezone.utc).timestamp() * 1000000)
    created_ats = pa.array([current_time_us + i for i in range(rows)], type=pa.timestamp('us'))
    
    # 4. item_types: duplicate a smaller array to fill the rows
    types_list = ["electronics", "clothing", "home", "toys", "books"]
    item_types = pa.array([types_list[i % 5] for i in range(rows)])
    
    # 5. is_active
    is_active = pa.array([bool(i % 2) for i in range(rows)])
    
    # 6. loyalty_points
    loyalty_points = pa.array([i % 10000 for i in range(rows)])
    
    # 7. regions
    regions_list = ["NA", "EMEA", "APAC", "LATAM"]
    regions = pa.array([regions_list[i % 4] for i in range(rows)])
    
    # 8. session_durations
    session_durations = pa.array([float(i % 3600) for i in range(rows)])
    
    data = [
        customer_ids,
        transaction_amounts,
        created_ats,
        item_types,
        is_active,
        loyalty_points,
        regions,
        session_durations
    ]
    
    names = [
        "customer_id", 
        "transaction_amount", 
        "created_at", 
        "item_type",
        "is_active",
        "loyalty_points",
        "region",
        "session_duration_sec"
    ]
    return pa.Table.from_arrays(data, names=names)


import threading
import concurrent.futures

class ThroughputTracker:
    def __init__(self):
        self._lock = threading.Lock()
        self.total_bytes = 0
        self.total_rows = 0
        self.start_time = time.time()

    def update(self, byte_count, row_count):
        with self._lock:
            self.total_bytes += byte_count
            self.total_rows += row_count

    def print_stats(self):
        elapsed = time.time() - self.start_time
        gb_sent = self.total_bytes / (1024**3)
        mb_per_sec = (self.total_bytes / (1024**2)) / elapsed
        # Using carriage return to overwrite the same line in stdout
        print(f"\r[Throughput] {gb_sent:.2f} GB sent | Speed: {mb_per_sec:.2f} MB/s | Rows: {self.total_rows:,}", end="")

def worker_task(project_id: str, dataset_id: str, table_id: str, thread_id: int, batches_to_send: int, rows_per_batch: int, schema_bytes: bytes, tracker: ThroughputTracker):
    """A single worker thread that creates its own stream and uploads a portion of the data."""
    # 1. Create a NEW client instance per thread for maximum throughput
    bq_storage_write_client = bigquery_storage_v1.BigQueryWriteClient()
    parent = bq_storage_write_client.table_path(project_id, dataset_id, table_id)
    
    # 2. Create the COMMITTED Stream
    write_stream = gapic_types.WriteStream()
    write_stream.type_ = gapic_types.WriteStream.Type.COMMITTED
    
    write_stream_request = bq_storage_write_client.create_write_stream(
        parent=parent, write_stream=write_stream
    )
    stream_name = write_stream_request.name
    logging.debug(f"[Thread {thread_id}] Created COMMITTED stream: {stream_name}")

    # 3. Setup the initial AppendRowsRequest template with Schema
    request_template = gapic_types.AppendRowsRequest()
    request_template.write_stream = stream_name
    
    arrow_data = gapic_types.AppendRowsRequest.ArrowData()
    arrow_data.writer_schema.serialized_schema = schema_bytes
    request_template.arrow_rows = arrow_data
    
    append_rows_stream = AppendRowsStream(
        bq_storage_write_client,
        request_template,
    )

    # 4. Stream Offsets for Exactly-Once (per stream)
    current_stream_offset = 0

    try:
        for i in range(batches_to_send):
            # Generate Data
            table = generate_batch(rows=rows_per_batch)
            # PyArrow Table does not have `serialize()`, so we convert it to a RecordBatch first.
            serialized_batch = table.to_batches()[0].serialize().to_pybytes()
            
            # The payload request definition
            request = gapic_types.AppendRowsRequest()
            request.arrow_rows.rows.serialized_record_batch = serialized_batch
            
            # EXACTLY-ONCE MAGIC
            request.offset = current_stream_offset
            
            # Send (Non-blocking)
            future = append_rows_stream.send(request)
            
            # Wait for acknowledgement to guarantee we can safely increment our offset
            response = future.result()
            
            # Increment tracking
            current_stream_offset += rows_per_batch
            tracker.update(len(serialized_batch), rows_per_batch)
            
            if i % 10 == 0: # Print stats periodically
               tracker.print_stats()
            
    except Exception as e:
        logging.error(f"[Thread {thread_id}] Append failed: {type(e)} - {e}")
    finally:
        # Finalize the stream
        try:
            bq_storage_write_client.finalize_write_stream(name=stream_name)
        except Exception as e:
            logging.error(f"[Thread {thread_id}] Error finalizing stream: {e}")
            
        try:
            append_rows_stream.close()
        except:
            pass
        logging.debug(f"[Thread {thread_id}] Finished writing {current_stream_offset} rows.")


def run_committed_stream_exactly_once():
    """Runs a multithreaded exactly-once load of 10GB of synthetic data."""
    project_id = os.environ.get("GCP_PROJECT_ID", "your-project-id")
    dataset_id = os.environ.get("BQ_DATASET_ID", "your_dataset")
    table_id = "storage_write_api_committed"
    
    logging.info(f"Targeting BigQuery Table: {project_id}.{dataset_id}.{table_id}")
    
    # Initialize a master client just to prepare the table and extract schema
    master_client = bigquery_storage_v1.BigQueryWriteClient()
    get_or_create_table(master_client, project_id, dataset_id, table_id)
    
    # Extract Schema for worker threads
    dummy_table = generate_batch(rows=1)
    schema_bytes = dummy_table.schema.serialize().to_pybytes()

    # 10 GB Payload Configuration
    total_rows_needed = 100_000_000  # Approx 10 GB
    rows_per_batch = 50_000          # ~5 MB per batch
    total_batches = total_rows_needed // rows_per_batch # 2000 batches
    
    num_threads = 20
    batches_per_thread = total_batches // num_threads 

    tracker = ThroughputTracker()
    
    logging.info(f"Starting Multithreaded Run. Target: ~10GB ({total_rows_needed:,} rows)")
    logging.info(f"Using {num_threads} Threads. Each sending {batches_per_thread} batches of {rows_per_batch} rows.")
    
    start_time = time.time()
    
    with concurrent.futures.ThreadPoolExecutor(max_workers=num_threads) as executor:
        futures = []
        for i in range(num_threads):
            futures.append(
                executor.submit(
                    worker_task, 
                    project_id, 
                    dataset_id, 
                    table_id, 
                    i, 
                    batches_per_thread, 
                    rows_per_batch, 
                    schema_bytes, 
                    tracker
                )
            )
        
        # Wait for all threads to finish
        concurrent.futures.wait(futures)
        
        # Check for exceptions in threads
        for future in futures:
            try:
                future.result()
            except Exception as e:
                logging.error(f"Thread failed with exception: {e}")

    end_time = time.time()
    elapsed_seconds = end_time - start_time
    elapsed_minutes = elapsed_seconds / 60.0

    # Final newline for tracker formatting
    print()
    logging.info("Test Complete.")
    logging.info(f"Total Upload Time: {elapsed_minutes:.2f} minutes ({elapsed_seconds:.2f} seconds)")
    logging.info(f"Please check the table `{project_id}.{dataset_id}.{table_id}` manually.")

if __name__ == "__main__":
    run_committed_stream_exactly_once()
