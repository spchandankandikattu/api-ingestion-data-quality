"""Data quality checks on each new batch, before it touches the silver table.

Each check returns a result with a severity:
  critical -> the batch is quarantined and the run fails (bad data never reaches silver)
  warning  -> logged in the report, batch is loaded
"""
from dataclasses import dataclass, asdict

import pandas as pd

REQUIRED = ["event_id", "event_time", "updated_at", "magnitude", "latitude", "longitude", "depth_km"]


@dataclass
class Check:
    name: str
    severity: str
    passed: bool
    failed_rows: int
    detail: str = ""


def run_checks(df: pd.DataFrame, window_end=None):
    results = []
    if df.empty:
        return [Check("batch_not_empty", "warning", False, 0, "no events in window")]

    missing_cols = [c for c in REQUIRED if c not in df.columns]
    results.append(Check("schema_has_required_columns", "critical", not missing_cols, len(missing_cols), ", ".join(missing_cols)))
    if missing_cols:
        return results

    def add(name, severity, bad_mask, detail=""):
        n = int(bad_mask.sum())
        results.append(Check(name, severity, n == 0, n, detail))

    add("event_id_not_null", "critical", df["event_id"].isna())
    add("event_time_not_null", "critical", df["event_time"].isna())
    add("latitude_in_range", "critical", ~df["latitude"].between(-90, 90))
    add("longitude_in_range", "critical", ~df["longitude"].between(-180, 180))
    add("magnitude_in_range", "critical", df["magnitude"].notna() & ~df["magnitude"].between(-2, 10), "-2 to 10")
    add("depth_plausible", "warning", df["depth_km"].notna() & ~df["depth_km"].between(-10, 800), "-10 to 800 km")
    add("magnitude_not_null", "warning", df["magnitude"].isna())
    add("updated_not_before_event", "warning", df["updated_at"] < df["event_time"])
    if window_end is not None:
        add("no_future_events", "critical", df["event_time"] > pd.Timestamp(window_end, tz="UTC") + pd.Timedelta(hours=1))
    dup = df.duplicated("event_id", keep=False) & ~df.duplicated(["event_id", "updated_at"], keep=False)
    add("duplicate_ids_differ_only_by_version", "warning", dup, "same id with different versions in one batch (expected occasionally)")
    reviewed_share = (df["status"] == "reviewed").mean() if "status" in df else None
    results.append(Check("share_reviewed_info", "warning", True, 0, f"{reviewed_share:.0%} reviewed" if reviewed_share is not None else ""))
    return results


def summarise(results):
    critical = [r for r in results if r.severity == "critical" and not r.passed]
    return {"passed": not critical, "critical_failures": [r.name for r in critical],
            "warnings": [r.name for r in results if r.severity == "warning" and not r.passed],
            "checks": [asdict(r) for r in results]}
