**Peach User Partitioner — Service Documentation**

**Overview:**
- **Purpose:** Process incoming S3 JSON event files, partition events by event type, and produce hourly unique-user lists to support near-real-time DAU/WAU/MAU calculations.
- **Repository:** This implementation lives in the repository root and source under [src](src).

**Key Behaviors:**
- Ingest S3 events via SQS messages and read original JSON files from S3.
- Partition raw events by `event_type` and upload per-event-type files to the configured `events_by_type` partition.
- Aggregate unique `user_id`s per UTC hour and write gzipped JSON files containing {"hour": "YYYY-MM-DDTHH", "user_ids": [...]}. These are uploaded under the `user` partition folder.
- Optionally convert JSON event files to Parquet using `src/parquet_converter.py`.

**Parquet file contents:**
- The parquet output is produced by `src/parquet_converter.py`.
- For mixed event inputs, DuckDB uses `read_json_auto(..., union_by_name=true)` to infer a table schema from JSON.
- Each row in the resulting Parquet file represents one event record.
- Column names in Parquet are derived from the JSON keys in the source events. Nested JSON fields become nested Parquet columns when DuckDB can infer them.
- Example columns often include timestamp/event time fields, event type, user identifiers, and other event payload fields depending on the source data.

**S3 layout and naming conventions:**
- Incoming files: typically `peach-events/<frequency>/<topic>_events/<date>/<filename>.json.gz`.
- Partitioned event files: uploaded under the folder configured by `FOLDER_PARTITIONED` (default `events_by_type`), e.g. `events_by_type/<event_type>/...`.
- Hourly unique-user files: uploaded under `events_by_type/user/.../<hour>/user_<hour>.json.gz` where `<hour>` is `YYYY-MM-DDTHH` (UTC). Each file contains a JSON object:

```
{
  "hour": "2026-06-02T13",
  "user_ids": ["user1", "user2", ...]
}
```
- Daily unique-user files: uploaded under `events_by_type/user/daily/<date>/user_<date>.json.gz` where `<date>` is `YYYY-MM-DD`. Each file contains a JSON object:

```
{
  "date": "2026-06-02",
  "user_ids": ["user1", "user2", ...]
}
```

**How the hourly aggregation works:**
- For each input JSON event the partitioner attempts to extract a user identifier using common keys (`user_id`, `userId`, `visitor_id`, `distinct_id`, `anonymous_id`, etc.) and the event timestamp using common timestamp keys (`time`, `timestamp`, `event_time`, `eventTime`, ...).
- The event timestamp is normalized to UTC and the hour is formatted as `YYYY-MM-DDTHH`.
- Unique user ids are deduplicated using an in-memory set per hour while processing a single input file.
- After processing the input file, each hour's aggregated list is written to a gzipped JSON file and uploaded to S3.

**DuckDB example for DAU/WAU/MAU:**
- The hourly user records are easiest to query directly from the `user` partition.
- See [EXAMPLES.md](EXAMPLES.md) for complete DuckDB session examples.

**Querying daily unique-user files:**
- Use the daily user partition for fast day-level DAU and retention without re-aggregating hourly files.
- See [EXAMPLES.md](EXAMPLES.md) for daily read queries, WAU/MAU calculations, and WoW analysis.

**Retention and week-over-week guidance:**
- The correct pattern is to use the same window semantics across metrics: `1d` for daily retention, `7d` for weekly retention, and `30d` for monthly retention.
- For `w1 by day`, derive daily cohorts from the hourly user files, then measure who returns exactly 7 days later on the same calendar day.
- If your core metric is hourly, use exact hours. If your core metric is daily, aggregate hourly data into dates first.
- Use hourly comparisons when you want hour-over-hour change, and use daily cohorts when you want day-over-day or week-over-week behavior.
- For week-over-week analysis, comparing the same hour on the same weekday is appropriate when the business cares about hourly patterns; comparing the same calendar day is appropriate for daily retention.
- Comparing `1d` vs `7d` is usually done at the same aggregation level: daily cohorts for daily/weekly retention and hourly groups for hour-over-hour comparisons.

For detailed retention, cohort, and WoW analysis examples, see [EXAMPLES.md](EXAMPLES.md).

**Configuration (environment variables in `src/config.py`):**
- `SQS_EVENT_QUEUE` — SQS queue name (default `event_type_partitioner`).
- `FOLDER_PARTITIONED` — root folder for partitioned files (default `events_by_type`).
- `DEST_BUCKET` — optional destination bucket (fallback: original bucket).
- Logging, sampling, and DuckDB tuning options are in `src/config.py`.

**Running locally (development):**
1. Create a Python venv and install dependencies:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m pip install -r src/indexer/requirements.txt # if needed
```

2. Run tests:

```bash
python -m pip install pytest pytest-mock pytest-cov duckdb boto3 orjson prometheus_client sentry-sdk
python -m pytest -q
```

3. Dry run partitioner against a sample SQS message / local file by adapting `main()` in `src/partitioner.py` or invoking the `partitioner()` function from a short script.

**Testing:**
- Unit tests are under `src/tests` and were validated (27 tests passed).
- To add tests for the hourly aggregation, add tests that call `_extract_user_id`, `_extract_event_hour`, and a small integration test that processes a sample file and validates uploaded keys (mock S3 client or run against a test bucket).

**Deployment & CI notes:**
- Container images are defined in the repository (e.g. `python.Dockerfile`, `converter.Dockerfile`).
- Ensure AWS credentials used in runtime have S3 write and SQS read/delete permissions.
- Consider adding lifecycle rules or compaction for the `user` partition if hourly files accumulate quickly (e.g., daily consolidation into Parquet).

**Limitations & considerations:**
- Current aggregation uses in-memory sets per input file — if a single input file covers many hours or contains huge cardinalities this can grow memory usage. For very large files consider streaming count-min sketch or external aggregation (e.g., DynamoDB, Redis, or incremental S3-based partial aggregation).
- Extraction of `user_id` and timestamp uses heuristics; ensure event schemas are stable or extend extractors to support schema versions.

**Next steps (optional):**
- Add unit tests covering `_extract_user_id` and `_extract_event_hour`.
- Add an integration test that uses a mocked `boto3` S3 client to assert uploaded keys and payloads.
- Add a small consumer that computes DAU/WAU/MAU from the `user` partition (e.g., hourly job that reads last N hours and computes metrics).

Contact: repository owner for follow-up and schema clarifications.
