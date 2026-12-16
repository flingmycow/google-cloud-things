SELECT
  start_timestamp,
  project_id,
  dataset_id,
  table_id,
  stream_type,
  error_code,
  total_requests,
  total_rows,
  total_input_bytes,
  ROUND(total_input_bytes / (1024 * 1024 * 1024),3) AS total_input_gb
FROM
  `YOUR_PROJECT_ID`.`region-us`.`INFORMATION_SCHEMA.WRITE_API_TIMELINE`
ORDER BY
  start_timestamp DESC;