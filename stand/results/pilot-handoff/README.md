# MQAutoScaler pilot stand handoff

The archive contains 24 write-only stand runs and a run index (`runs.csv`).
Pending replica runs: none.

Use `datasets/runs/<profile>/stand/<run_id>/metrics.csv` for direct `mqsim compare` or `mqsim fit`.
The CSV uses elapsed seconds and canonical `mq:*` labels. Only the PostgreSQL
`write_result` caller label is mapped from `enricher` to `postgres` in CSV.
The original Prometheus Parquet retains the caller label and scrape time.

The pilot is `publish -> ingest -> events-raw -> enricher -> PostgreSQL`.
Profile counts are replayed as supplied (scale 1); all runs use six Kafka partitions.
Zero-load latency samples are empty when there are no observations.
