"""
Sample to write synthetic data using BigQuery Storage Write API with PyArrow and Multithreading.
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
        self.serialized_batches: List[bytes] = []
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
            serialized = table.to_batches()[0].serialize().to_pybytes()
            self.serialized_batches.append(serialized)
            
    def get_batch_iterator(self) -> Iterator[bytes]:
        """Returns an infinite iterator cycling through the pre-computed pool."""
        while True:
            for batch in self.serialized_batches:
                yield batch


def worker_write_data(
    bq_storage_write_client: bigquery_storage_v1.BigQueryWriteClient,
    project_id: str,
    dataset_id: str,
    table_id: str,
    target_gb_per_thread: float,
    worker_id: int,
    batch_generator: PrecomputedBatchGenerator
):
    """Worker function to write pre-computed data to BigQuery using Async Appends."""
    global total_rows, total_bytes
    
    write_stream_name = f"projects/{project_id}/datasets/{dataset_id}/tables/{table_id}/_default"
    
    # 1GB in bytes
    target_bytes_thread = target_gb_per_thread * 1024 * 1024 * 1024
    thread_bytes = 0
    thread_rows = 0
    
    # Use the generator pool
    batch_iterator = batch_generator.get_batch_iterator()
    rows_per_batch = batch_generator.rows_per_batch
    
    # build the request template
    request_template = gapic_types.AppendRowsRequest()
    request_template.write_stream = write_stream_name
    
    arrow_data = gapic_types.AppendRowsRequest.ArrowData()
    arrow_data.writer_schema.serialized_schema = batch_generator.schema_bytes #provide the schema
    request_template.arrow_rows = arrow_data
    
    # Create INDEPENDENT stream for this thread using SHARED client
    append_rows_stream = AppendRowsStream(
        bq_storage_write_client,
        request_template,
    )
    
    # this example uses each thread to send .5GB of data
    logging.info(f"Worker {worker_id}: Started. Target: {target_bytes_thread/1024/1024:.2f} MB")
    
    # ASYNC QUEUE
    inflight_futures = deque()
    MAX_INFLIGHT = 20  # Keep up to 20 requests in flight and prevent computer from running out of memory of holding futures
    
    try:
        while thread_bytes < target_bytes_thread:
            # Get next pre-computed batch
            batch_content = next(batch_iterator)
            batch_size = len(batch_content)
            
            request = gapic_types.AppendRowsRequest() #reuses schema & params from the beginning; makes request leaner
            request.arrow_rows.rows.serialized_record_batch = batch_content
            
            # Send (Non-blocking usually)
            try:
                future = append_rows_stream.send(request) #non-blocking
                inflight_futures.append((future, batch_size, rows_per_batch)) #puts the future into this queue
            except Exception as e:
                logging.error(f"Worker {worker_id}: Send failed: {e}. Re-initializing...")
                # If send fails, we might need to reset stream and retry current batch
                # For simplicity here, we count it as failed/skipped or retry logic would be complex
                # Ideally, recreate stream and retry.
                try:
                    append_rows_stream.close()
                except: pass
                append_rows_stream = AppendRowsStream(bq_storage_write_client, request_template)
                # Retry once
                try:
                    future = append_rows_stream.send(request)
                    inflight_futures.append((future, batch_size, rows_per_batch))
                except Exception as retry_e:
                    logging.error(f"Worker {worker_id}: Retry failed: {retry_e}. Skipping batch.")
                    continue

            # Check queue size of futures
            while len(inflight_futures) >= MAX_INFLIGHT:
                # Wait for the oldest future
                oldest_future, size, rows = inflight_futures.popleft()
                try:
                    _ = oldest_future.result()
                    # Only update stats AFTER successful result
                    thread_bytes += size
                    thread_rows += rows
                    with total_rows_lock:
                        total_rows += rows
                    with total_bytes_lock:
                        total_bytes += size
                except Exception as e:
                    logging.error(f"Worker {worker_id}: Append failed: {e}")

        # Drain remaining futures for thread when its finished
        while inflight_futures:
            future, size, rows = inflight_futures.popleft()
            try:
                _ = future.result()
                thread_bytes += size
                thread_rows += rows
                with total_rows_lock:
                    total_rows += rows
                with total_bytes_lock:
                    total_bytes += size
            except Exception as e:
                logging.error(f"Worker {worker_id}: Drain failed: {e}")

    finally:
        try:
            append_rows_stream.close()
        except Exception:
            pass
        
    logging.info(f"Worker {worker_id}: Finished. Written {thread_rows} rows.")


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


def run_bq_write_test_parallel(target_gb: float = 10.0, num_threads: int = 20):
    """Main function to run parallel BigQuery Write Test."""
    project_id = os.environ.get("GCP_PROJECT_ID", "your-project-id")
    dataset_id = os.environ.get("BQ_DATASET_ID", "your_dataset")
    table_id = "storage_write_api_multiple"
    
    logging.info(f"Starting Parallel BigQuery Write Test targeting {project_id}.{dataset_id}.{table_id}")
    logging.info(f"Target Data Size: {target_gb} GB | Threads: {num_threads}")
    
    # Initialize Shared Client ONCE
    bq_storage_write_client = bigquery_storage_v1.BigQueryWriteClient()
    
    # Initialize Pre-computed Data Pool
    batch_generator = PrecomputedBatchGenerator(rows_per_batch=50000, pool_size=50) # Buffer 50 batches
    
    target_gb_per_thread = target_gb / num_threads
    
    monitor_thread = threading.Thread(target=monitor_progress, args=(target_gb,))
    monitor_thread.daemon = True
    monitor_thread.start()
    
    start_time = time.time()
    
    with concurrent.futures.ThreadPoolExecutor(max_workers=num_threads) as executor:
        futures = []
        for i in range(num_threads):
            futures.append(executor.submit(
                worker_write_data, 
                bq_storage_write_client, # Pass shared client
                project_id, 
                dataset_id, 
                table_id, 
                target_gb_per_thread, 
                i,
                batch_generator # Pass shared data pool
            ))
            
        concurrent.futures.wait(futures)
        
    elapsed = time.time() - start_time
    logging.info(f"ALL WORKERS FINISHED.")
    logging.info(f"Total Rows: {total_rows:,}")
    logging.info(f"Total Bytes: {total_bytes / 1024 / 1024:.2f} MB")
    logging.info(f"Total Time: {elapsed:.2f}s")
    logging.info(f"Final Avg Throughput: {(total_bytes / 1024 / 1024) / elapsed:.2f} MB/s")


if __name__ == "__main__":
    # Default to 10GB with 20 threads (approx 0.5GB per thread)
    run_bq_write_test_parallel(target_gb=10.0, num_threads=20)