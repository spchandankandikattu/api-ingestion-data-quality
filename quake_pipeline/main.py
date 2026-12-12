"""CLI

    python -m quake_pipeline.main run                 # incremental run (first run loads last 30 days)
    python -m quake_pipeline.main run --days 90       # bigger first load
    python -m quake_pipeline.main report              # print gold tables
"""
import argparse
import json
import logging
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path

from .ingest import build_gold, connect, execute, fetch, flatten, upsert_silver, window, write_bronze
from .quality import run_checks, summarise

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("quake_pipeline")


def run(root="data", days=30, min_mag=2.5, payload=None, now=None):
    root = Path(root); root.mkdir(exist_ok=True)
    now = now or datetime.now(timezone.utc)
    con = connect(root)
    start, end = window(con, now, first_run_days=days)
    log.info("window %s -> %s", start, end)

    payload = payload if payload is not None else fetch(start, end, min_mag)
    bronze = write_bronze(payload, root, now)
    df = flatten(payload)
    report = summarise(run_checks(df, window_end=end))
    report.update({"run_at": now.isoformat(), "rows": len(df), "bronze_file": str(bronze)})

    reports = root / "quality_reports"; reports.mkdir(exist_ok=True)
    (reports / f"{now:%Y%m%dT%H%M%S}.json").write_text(json.dumps(report, indent=2, default=str))

    if not report["passed"]:
        q = root / "quarantine"; q.mkdir(exist_ok=True)
        shutil.copy(bronze, q / bronze.name)
        execute(con, "INSERT INTO ingestion_log VALUES (?, ?, ?, ?, 0, 0, 'quarantined', ?)", [now, start, end, len(df), str(bronze)])
        log.error("critical checks failed: %s - batch quarantined", report["critical_failures"])
        con.close()
        return report

    inserted, updated = upsert_silver(con, df)
    build_gold(con, root)
    execute(con, "INSERT INTO ingestion_log VALUES (?, ?, ?, ?, ?, ?, 'success', ?)", [now, start, end, len(df), inserted, updated, str(bronze)])
    log.info("fetched %d, inserted %d, updated %d, warnings: %s", len(df), inserted, updated, report["warnings"] or "none")
    report.update({"inserted": inserted, "updated": updated})
    con.close()
    return report


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run"); r.add_argument("--root", default="data"); r.add_argument("--days", type=int, default=30)
    r.add_argument("--min-mag", type=float, default=2.5)
    rep = sub.add_parser("report"); rep.add_argument("--root", default="data")
    a = ap.parse_args()
    if a.cmd == "run":
        sys.exit(0 if run(a.root, a.days, a.min_mag)["passed"] else 1)
    con = connect(a.root)
    print(con.sql("SELECT * FROM gold_region_30d LIMIT 15"))
    print(con.sql("SELECT * FROM gold_daily ORDER BY day DESC LIMIT 10"))
    print(con.sql("SELECT * FROM ingestion_log ORDER BY run_at DESC LIMIT 5"))


if __name__ == "__main__":
    main()
