# API Ingestion with Data Quality Checks (USGS Earthquakes)

An incremental ingestion pipeline for the USGS earthquake API with a bronze / silver / gold layout, data quality
gates that quarantine bad batches, correct handling of revised records, and a scheduled GitHub Actions run.

**Tools:** Python, DuckDB, pandas, requests, GitHub Actions, pytest

## Flow
```
USGS API (incremental window) -> bronze: raw gzipped JSON per run (never changed)
                              -> flatten -> quality checks --critical fail--> quarantine/, run exits 1
                                                           --pass--> silver: DuckDB `events` (upsert)
                                                                  -> gold: daily stats, 30-day region stats (+ CSV)
                              -> quality report JSON per run, ingestion_log table
```

## Things that make it production-like
- **Incremental:** each run starts from the latest event already loaded, minus a 2-day lookback.
- **Revisions:** USGS updates magnitude/location after the first report. The upsert only replaces a row when the
  incoming `updated` timestamp is newer, so an old version arriving late can't overwrite a newer one (tested).
- **Quality gates** (`quake_pipeline/quality.py`): schema, null IDs/times, latitude/longitude/magnitude ranges,
  no future events = critical; depth range, null magnitude, update-before-event, in-batch duplicates = warning.
- **Retries with backoff** on 429/5xx.
- **Scheduled** every 6 hours on GitHub Actions; the DuckDB file is carried between runs with the Actions cache and
  reports are uploaded as artifacts.

## Run
```bash
pip install -r requirements.txt
python -m quake_pipeline.main run --days 30
python -m quake_pipeline.main report
pytest -q
```

## Author

**S P Chandan Kandikattu** - [LinkedIn](https://www.linkedin.com/in/<your-profile>)
