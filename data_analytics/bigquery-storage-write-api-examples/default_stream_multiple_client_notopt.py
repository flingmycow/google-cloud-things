"""
Script to demonstrate SLOW/UNOPTIMIZED BigQuery Storage Write API usage.
Targeting high latency due to connection overhead per batch.
This script RE-INITIALIZES the BigQueryWriteClient for EVERY batch.
"""
import logging
import os
import uuid
import time
import random
import datetime
import concurrent.futures
import threading
from typing import List, Iterator
from collections import deque

import pyarrow as pa
from google.cloud import bigquery_storage_v1
from google.cloud.bigquery_storage_v1 import types as gapic_types
from google.cloud.bigquery_storage_v1.writer import AppendRowsStream

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# Shared statistics
total_rows_lock = threading.Lock()
total_bytes_lock = threading.Lock()
total_rows = 0
total_bytes = 0

class PrecomputedBatchGenerator:
    """Generates a pool of serialized batches to reduce CPU overhead during load tests."""
    
    def __init__(self, rows_per_batch: int = 50000, pool_size: int = 20):
        self.rows_per_batch = rows_per_batch
        self.pool_size = pool_size
        self.serialized_batch_pyarrow_tables: List[pa.Table] = [] # Store as pa.Table, not bytes for this unopt script
        self.schema_bytes: bytes = b""
        
        logging.info(f"Generating pool of {pool_size} pre-computed batches ({rows_per_batch} rows each)...")
        self._generate_pool()
        logging.info("Pool generation complete.")

    def _generate_batch(self, rows: int) -> pa.Table:
        """Generates a single PyArrow Table with dummy data."""
        customer_ids = [str(uuid.uuid4()) for _ in range(rows)]
        transaction_amounts = [round(random.uniform(10.0, 500.0), 2) for _ in range(rows)]
        current_time = datetime.datetime.now(datetime.timezone.utc)
        created_ats = [current_time for _ in range(rows)]
        item_types = [random.choice(["electronics", "clothing", "home", "toys", "books"]) for _ in range(rows)]
        
        data = [
            pa.array(customer_ids),
            pa.array(transaction_amounts),
            pa.array(created_ats),
            pa.array(item_types),
        ]
        names = ["customer_id", "transaction_amount", "created_at", "item_type"]
        return pa.Table.from_arrays(data, names=names)

    def _generate_pool(self):
        """Populates the pool with serialized record batches."""
        # Generate one batch to get schema
        dummy_table = self._generate_batch(rows=1)
        self.schema_bytes = dummy_table.schema.serialize().to_pybytes()
        
        for _ in range(self.pool_size):
            table = self._generate_batch(rows=self.rows_per_batch)
            self.serialized_batch_pyarrow_tables.append(table)
            
    def get_batch_iterator(self) -> Iterator[pa.Table]:
        """Returns an infinite iterator cycling through the pre-computed pool."""
        while True:
            for table in self.serialized_batch_pyarrow_tables:
                yield table


def append_rows_with_pyarrow_unoptimized(
        pyarrow_table: pa.Table,
        project_id: str,
        dataset_id: str,
        table_id: str,
):
    """
    Writes a single batch to BigQuery by creating a NEW Client and Stream.
    THIS IS INTENTIONALLY INEFFICIENT.
    """
    # 1. New Client Creation (Expensive!)
    # logging.info(f"Worker {threading.get_ident()}: Creating Client...")
    bqstorage_write_client = bigquery_storage_v1.BigQueryWriteClient()

    # 2. Create request_template.
    request_template = gapic_types.AppendRowsRequest()
    request_template.write_stream = (
        f"projects/{project_id}/datasets/{dataset_id}/tables/{table_id}/_default"
    )
    arrow_data = gapic_types.AppendRowsRequest.ArrowData()
    arrow_data.writer_schema.serialized_schema = (
        pyarrow_table.schema.serialize().to_pybytes()
    )
    request_template.arrow_rows = arrow_data

    # 3. Create AppendRowsStream (Expensive Handshake!)
    # logging.info(f"Worker {threading.get_ident()}: Creating Stream...")
    append_rows_stream = AppendRowsStream(
        bqstorage_write_client,
        request_template,
    )

    # 4. Create request with table data.
    request = gapic_types.AppendRowsRequest()
    request.arrow_rows.rows.serialized_record_batch = (
        pyarrow_table.to_batches()[0].serialize().to_pybytes()
    )

    # 5. Send request (Unary-like behavior)
    try:
        # logging.info(f"Worker {threading.get_ident()}: Sending...")
        future = append_rows_stream.send(request)
        # 6. Wait for result (Blocking!)
        # logging.info(f"Worker {threading.get_ident()}: Waiting...")
        future.result()
        # logging.info(f"Worker {threading.get_ident()}: Done!")
    finally:
        # 7. Close Stream
        try:
            append_rows_stream.close()
        except:
            # We don't care if it fails to close, it's already closed or failing.
            pass
        # Client also gets garbage collected
        pass


def monitor_progress(target_gb: float):
    """Monitor and log overall progress with Avg and Current throughput."""
    start_time = time.time()
    last_time = start_time
    last_bytes = 0
    target_bytes = target_gb * 1024 * 1024 * 1024
    
    logging.info("Starting progress monitor...")
    
    while True:
        time.sleep(5)
        current_time = time.time()
        current_bytes = total_bytes
        current_rows = total_rows
        
        elapsed_total = current_time - start_time
        elapsed_interval = current_time - last_time
        
        if elapsed_total == 0 or elapsed_interval == 0: continue
        
        # Calculate stats
        bytes_interval = current_bytes - last_bytes
        
        avg_throughput_mbps = (current_bytes / 1024 / 1024) / elapsed_total
        current_throughput_mbps = (bytes_interval / 1024 / 1024) / elapsed_interval
        
        progress_pct = (current_bytes / target_bytes) * 100
        
        logging.info(
            f"PROGRESS: {progress_pct:.1f}% | "
            f"Elapsed: {elapsed_total:.1f}s | "
            f"Sent: {current_rows:,} rows ({current_bytes/1024/1024:.1f} MB) | "
            f"Avg Speed: {avg_throughput_mbps:.1f} MB/s | "
            f"Curr Speed: {current_throughput_mbps:.1f} MB/s"
        )
        
        last_time = current_time
        last_bytes = current_bytes
        
        if current_bytes >= target_bytes:
            break


def worker_wrapper(batch, project_id, dataset_id, table_id):
    """Wrapper to update stats after sending."""
    global total_rows, total_bytes
    try:
        batch_size_bytes = batch.nbytes # Approximation
        num_rows = batch.num_rows
        
        append_rows_with_pyarrow_unoptimized(batch, project_id, dataset_id, table_id)
        
        with total_rows_lock:
            total_rows += num_rows
        with total_bytes_lock:
            total_bytes += batch_size_bytes
            
    except Exception as e:
        logging.error(f"Worker failed to write batch: {e}")


def run_unoptimized_benchmark(target_gb: float = 1.0, num_threads: int = 20):
    """Main function to run UNOPTIMIZED BigQuery Write Test."""
    project_id = os.environ.get("GCP_PROJECT_ID", "your-project-id")
    dataset_id = os.environ.get("BQ_DATASET_ID", "your_dataset")
    table_id = "storage_write_api_multiple_unoptimized"
    
    logging.info(f"Starting UNOPTIMIZED BigQuery Write Test targeting {project_id}.{dataset_id}.{table_id}")
    logging.info(f"Target Data Size: {target_gb} GB | Threads: {num_threads}")
    logging.warning("This script will be SLOW due to re-creating client/stream per batch.")
    
    # Initialize Pre-computed Data Pool
    # Using smaller batches might exacerbate the issue (more overhead per row), 
    # but let's stick to 50k to be comparable to optimized.
    batch_generator = PrecomputedBatchGenerator(rows_per_batch=50000, pool_size=50)
    batch_iterator = batch_generator.get_batch_iterator()
    
    monitor_thread = threading.Thread(target=monitor_progress, args=(target_gb,))
    monitor_thread.daemon = True
    monitor_thread.start()
    
    start_time = time.time()
    
    # We need to manually feed the executor because we don't have a specific number of tasks up front
    # We just want to run until target_gb is reached.
    
    target_bytes = target_gb * 1024 * 1024 * 1024
    
    with concurrent.futures.ThreadPoolExecutor(max_workers=num_threads) as executor:
        futures = []
        
        # Initial fill
        for _ in range(num_threads * 2):
            if total_bytes >= target_bytes: break
            batch = next(batch_iterator)
            futures.append(executor.submit(worker_wrapper, batch, project_id, dataset_id, table_id))
            
        # Keep feeding
        while total_bytes < target_bytes:
            # Check for completed futures
            # This is a bit rough, but simple enough for a benchmark script
            # We want to keep `num_threads` active.
            
            # Remove done futures
            futures = [f for f in futures if not f.done()]
            
            # Fill up to capacity
            while len(futures) < num_threads * 2 and total_bytes < target_bytes:
                batch = next(batch_iterator)
                futures.append(executor.submit(worker_wrapper, batch, project_id, dataset_id, table_id))
            
            time.sleep(0.1)
            
        concurrent.futures.wait(futures)
        
    elapsed = time.time() - start_time
    logging.info(f"ALL WORKERS FINISHED.")
    logging.info(f"Total Rows: {total_rows:,}")
    logging.info(f"Total Bytes: {total_bytes / 1024 / 1024:.2f} MB")
    logging.info(f"Total Time: {elapsed:.2f}s")
    logging.info(f"Final Avg Throughput: {(total_bytes / 1024 / 1024) / elapsed:.2f} MB/s")


if __name__ == "__main__":
    # Default to 1GB to avoid running forever, as this is the SLOW version
    run_unoptimized_benchmark(target_gb=1.0, num_threads=20)