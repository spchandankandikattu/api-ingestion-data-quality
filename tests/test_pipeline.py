import json
from datetime import datetime, timezone
from pathlib import Path

from quake_pipeline.ingest import connect, flatten
from quake_pipeline.main import run
from quake_pipeline.quality import run_checks, summarise

FIX = Path(__file__).parent / "fixtures"
load = lambda n: json.loads((FIX / f"{n}.json").read_text())
NOW = datetime(2025, 5, 2, tzinfo=timezone.utc)


def test_flatten_and_region():
    df = flatten(load("batch_good"))
    assert len(df) == 3
    assert set(df["region"]) == {"CA", "Fiji region", "Fiji"}
    assert df.loc[df.event_id == "ci3", "mag_band"].item() == "5-5.9"


def test_good_batch_loads_and_builds_gold(tmp_path):
    rep = run(tmp_path, payload=load("batch_good"), now=NOW)
    assert rep["passed"] and rep["inserted"] == 3
    assert (tmp_path / "gold" / "gold_daily.csv").exists()


def test_revision_updates_existing_event(tmp_path):
    run(tmp_path, payload=load("batch_good"), now=NOW)
    rep = run(tmp_path, payload=load("batch_revised"), now=NOW)
    assert rep["inserted"] == 1 and rep["updated"] == 1
    con = connect(tmp_path)
    assert con.execute("SELECT magnitude FROM events WHERE event_id='ci1'").fetchone()[0] == 3.4
    assert con.execute("SELECT count(*) FROM events").fetchone()[0] == 4
    con.close()


def test_older_version_does_not_overwrite(tmp_path):
    run(tmp_path, payload=load("batch_revised"), now=NOW)
    run(tmp_path, payload=load("batch_good"), now=NOW)          # older version of ci1 arrives later
    con = connect(tmp_path)
    assert con.execute("SELECT magnitude FROM events WHERE event_id='ci1'").fetchone()[0] == 3.4
    con.close()


def test_bad_batch_is_quarantined(tmp_path):
    rep = run(tmp_path, payload=load("batch_bad"), now=NOW)
    assert not rep["passed"] and "latitude_in_range" in rep["critical_failures"]
    assert list((tmp_path / "quarantine").glob("*.json.gz"))
    con = connect(tmp_path)
    assert con.execute("SELECT count(*) FROM events").fetchone()[0] == 0
    con.close()


def test_empty_batch_is_ok():
    s = summarise(run_checks(flatten({"features": []})))
    assert s["passed"]
