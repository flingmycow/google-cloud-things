"""Sample to write synthetic data using BigQuery Storage Write API with PyArrow.
Targeting high throughput for 10GB+ data load.
"""
import logging
import os
import uuid
import time
import random
import datetime

import pyarrow as pa
from google.cloud import bigquery_storage_v1
from google.cloud.bigquery_storage_v1 import types as gapic_types
from google.cloud.bigquery_storage_v1.writer import AppendRowsStream

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

def create_dummy_data(rows: int = 50000) -> pa.Table:
    """Generates a PyArrow Table with dummy data including timestamps."""
    customer_ids = [str(uuid.uuid4()) for _ in range(rows)]
    transaction_amounts = [round(random.uniform(10.0, 500.0), 2) for _ in range(rows)]
    # Use current UTC time for created_at
    current_time = datetime.datetime.now(datetime.timezone.utc)
    created_ats = [current_time for _ in range(rows)]
    
    data = [
        pa.array(customer_ids),
        pa.array(transaction_amounts),
        pa.array(created_ats),
    ]
    names = ["customer_id", "transaction_amount", "created_at"]
    
    return pa.Table.from_arrays(data, names=names)


def append_rows_with_pyarrow(
        pyarrow_table: pa.Table,
        project_id: str,
        dataset_id: str,
        table_id: str,
        storage_client: bigquery_storage_v1.BigQueryWriteClient,
        write_stream_name: str,
        append_rows_stream: AppendRowsStream = None
):
    """Appends rows to BigQuery table using the default stream."""
    
    if append_rows_stream is None:
        # Create request_template.
        request_template = gapic_types.AppendRowsRequest()
        request_template.write_stream = write_stream_name
        
        arrow_data = gapic_types.AppendRowsRequest.ArrowData()
        arrow_data.writer_schema.serialized_schema = (
            pyarrow_table.schema.serialize().to_pybytes()
        )
        request_template.arrow_rows = arrow_data

        # Create AppendRowsStream.
        append_rows_stream = AppendRowsStream(
            storage_client,
            request_template,
        )

    # Create request with table data.
    request = gapic_types.AppendRowsRequest()
    request.arrow_rows.rows.serialized_record_batch = (
        pyarrow_table.to_batches()[0].serialize().to_pybytes()
    )

    # Send request.
    future = append_rows_stream.send(request)
    return future, append_rows_stream


def run_bq_write_test(target_gb: float = 10.0):
    """Main function to run the BigQuery Storage Write API test."""
    project_id = os.environ.get("GCP_PROJECT_ID", "your-project-id")
    dataset_id = os.environ.get("BQ_DATASET_ID", "your_dataset")
    table_id = "storage_write_api_single"
    
    write_stream_name = f"projects/{project_id}/datasets/{dataset_id}/tables/{table_id}/_default"
    
    logging.info(f"Starting BigQuery Write Test targeting {project_id}.{dataset_id}.{table_id}")
    logging.info(f"Target Data Size: {target_gb} GB")

    try:
        bq_storage_write_client = bigquery_storage_v1.BigQueryWriteClient()
        
        # Configuration
        rows_per_batch = 50000 # ~2MB per batch depending on data
        # Calculate bytes per batch to estimate progress (approx)
        # 1 row ~ 36 bytes (UUID) + 8 bytes (double) + 8 bytes (timestamp) + overhead ~ 50-60 bytes?
        # Let's measure nicely.
        
        total_rows = 0
        total_bytes = 0
        start_time = time.time()
        
        # Initialize stream once if possible, but AppendRowsStream might need re-init if schema changes or connection drops.
        # For default stream, we can reuse.
        # However, purely reusing might allow us to hit throughput limits better.
        
        # Create an initial dummy batch to get schema
        dummy_table = create_dummy_data(rows=1)
        
        request_template = gapic_types.AppendRowsRequest()
        request_template.write_stream = write_stream_name
        
        arrow_data = gapic_types.AppendRowsRequest.ArrowData()
        arrow_data.writer_schema.serialized_schema = (
            dummy_table.schema.serialize().to_pybytes()
        )
        request_template.arrow_rows = arrow_data
        
        # Initialize the stream
        append_rows_stream = AppendRowsStream(
            bq_storage_write_client,
            request_template,
        )
        
        target_bytes = target_gb * 1024 * 1024 * 1024
        
        while total_bytes < target_bytes:
            batch_start = time.time()
            
            # 1. Generate Dummy Data
            pyarrow_table = create_dummy_data(rows=rows_per_batch)
            batch_bytes = pyarrow_table.nbytes
            
            # 2. Write to BigQuery
            request = gapic_types.AppendRowsRequest()
            request.arrow_rows.rows.serialized_record_batch = (
                pyarrow_table.to_batches()[0].serialize().to_pybytes()
            )
            
            try:
                future = append_rows_stream.send(request)
                _ = future.result() # Wait for ack
            except Exception as e:
                logging.error(f"Error appending batch: {e}. Re-initializing stream...")
                # Try to close cautiously
                try:
                    append_rows_stream.close()
                except Exception:
                    pass
                
                # Re-init stream
                # Note: Schema is constant, so we can reuse request_template
                append_rows_stream = AppendRowsStream(bq_storage_write_client, request_template)
                
                # Retry sending the batch once
                try:
                    future = append_rows_stream.send(request)
                    _ = future.result()
                except Exception as retry_e:
                    logging.error(f"Retry failed: {retry_e}. Skipping batch.")
                    continue

            total_rows += rows_per_batch
            total_bytes += batch_bytes
            
            elapsed = time.time() - start_time
            throughput_mbps = (total_bytes / 1024 / 1024) / elapsed
            progress_pct = (total_bytes / target_bytes) * 100
            
            if total_rows % (rows_per_batch * 10) == 0: # Log every 10 batches
                logging.info(f"Progress: {progress_pct:.2f}% | Rows: {total_rows} | Bytes: {total_bytes/1024/1024:.2f} MB | Speed: {throughput_mbps:.2f} MB/s | Elapsed: {elapsed:.2f}s")

        try:
            append_rows_stream.close()
        except Exception:
            pass

        logging.info(f"Finished processing. Total rows written: {total_rows}")
        logging.info(f"Total Time: {time.time() - start_time:.2f}s")
        logging.info(f"Average Throughput: {(total_bytes / 1024 / 1024) / (time.time() - start_time):.2f} MB/s")

    except Exception as e:
        logging.error(f"An error occurred during the test: {e}", exc_info=True)
    except KeyboardInterrupt:
        logging.info("Test stopped by user.")


if __name__ == "__main__":
    # Set target to 10GB
    run_bq_write_test(target_gb=10.0)