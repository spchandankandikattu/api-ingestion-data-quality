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
- **Scheduled** every 6 hours on GitHub Actions; the DuckDB file is carried between runs with the Actions cache,
  quality reports and gold CSVs are uploaded as artifacts, and each run writes a summary to its run page.

## Live results
The pipeline runs on GitHub Actions against the live USGS feed ([all runs](https://github.com/spchandankandikattu/api-ingestion-data-quality/actions)).
First load (15 Dec 2026): **2,309 earthquakes (M2.5+) from 15 Nov to 15 Dec 2026**, every critical check passed, nothing quarantined.

| Region (last 30 days) | Events | Avg mag | Max mag |
|---|---|---|---|
| Alaska | 1,206 | 3.21 | 7.4 |
| CA | 115 | 3.03 | 5.0 |
| Indonesia | 88 | 4.67 | 6.6 |
| Puerto Rico | 47 | 3.0 | 3.6 |
| Russia | 42 | 4.67 | 6.7 |

Later runs only fetch the window since the last loaded event (minus a 2-day lookback), and report how many events USGS revised.

## Run
```bash
pip install -r requirements.txt
python -m quake_pipeline.main run --days 30
python -m quake_pipeline.main report
python -m pytest -q
```

## Author

**S P Chandan Kandikattu** - [LinkedIn](https://www.linkedin.com/in/chandan-kandikattu/) · [GitHub](https://github.com/spchandankandikattu)
