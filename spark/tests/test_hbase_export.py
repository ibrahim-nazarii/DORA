"""Exports HBase : colonnes ImportTsv, fenêtre récente relative aux données, sel md5, timestamp inversé."""
import calendar
import hashlib
from datetime import datetime

import pytest
from helpers import make_config, make_event, window_events, write_datalake

from dora_pipeline import hbase_export, incidents, io, quality, transforms

DAYS = [f"2026-01-{day}" for day in range(10, 20)]
RECENT = ["2026-01-17", "2026-01-18", "2026-01-19"]

EXPECTED_COLUMNS = {
    "incidents": [
        "HBASE_ROW_KEY", "info:app_id", "info:app_name", "info:team_id", "info:criticality", "info:start_ts",
        "info:end_ts", "info:duration_minutes", "info:window_count", "info:event_count",
        "info:error_5xx_count", "info:max_error_5xx_rate", "info:max_sla_breach_rate", "info:rto_minutes",
        "info:rto_breached", "state:status", "state:severity", "state:trigger_type", "links:evidence_path",
        "links:detected_run_id",
    ],
    "app_status": [
        "HBASE_ROW_KEY", "HBASE_TS_KEY", "state:status", "state:day", "state:event_count",
        "state:error_5xx_rate", "state:sla_breach_rate", "state:p95_response_time_ms",
        "state:incident_window_count", "links:metrics_path", "links:last_incident_id",
    ],
    "error_requests": [
        "HBASE_ROW_KEY", "r:request_id", "r:app_id", "r:event_ts", "r:status_code", "r:error_code",
        "r:severity", "r:response_time_ms", "r:endpoint", "r:environment", "r:team_id", "r:trace_id",
        "l:event_id", "l:hdfs_partition_path",
    ],
    "sla_breaches_recent": [
        "HBASE_ROW_KEY", "b:event_ts", "b:request_id", "b:response_time_ms", "b:sla_ms", "b:sla_overshoot_ms",
        "b:status_code", "b:endpoint", "b:severity", "l:hdfs_partition_path",
    ],
}


def _lake_days():
    days = {}
    for day in DAYS:
        days[day] = [
            make_event(ts=f"{day}T10:00:00"),
            make_event("auth-service", ts=f"{day}T11:00:00"),
            make_event("crm-sync", ts=f"{day}T12:00:00", status=503, env="preprod"),
        ]
    days["2026-01-11"] += window_events("payment-api", "2026-01-11", 10, 10, errors=5)
    days["2026-01-18"] += window_events("payment-api", "2026-01-18", 14, 10, errors=5)
    days["2026-01-12"].append(make_event(ts="2026-01-12T08:00:00", rt=1000))        # dépassement ancien
    days["2026-01-18"].append(make_event(ts="2026-01-18T08:00:00", rt=1000))
    days["2026-01-19"] += [
        make_event(ts="2026-01-19T07:00:00", rt=1000),
        make_event(ts="2026-01-19T09:00:00", rt=1000),
        make_event(ts="2026-01-19T09:30:00", rt=1000, env="preprod"),               # hors prod
        make_event(ts="2026-01-19T13:00:00", status=404),                           # 4xx : pas d'export
    ]
    return days


@pytest.fixture(scope="module")
def exports(spark, tmp_path_factory):
    base = write_datalake(tmp_path_factory.mktemp("hbase"), _lake_days())
    config = make_config(base, run_id="run_hbase", recent_days=3)
    lookups = transforms.prepare_lookups(io.read_references(spark, config))
    validated = quality.validate(transforms.enrich_events(quality.type_columns(io.read_raw_logs(spark, config)),
                                                          lookups))
    events = transforms.events_output(validated, config.run_id).cache()
    found, flagged = incidents.build_incidents(events, lookups.apps, config)
    built = hbase_export.build_exports(events, found.cache(), flagged.cache(), config)
    return config, events, {name: df.collect() for name, df in built.items()}, built


def test_export_columns_follow_importtsv_order(exports):
    _, _, _, built = exports
    assert {name: df.columns for name, df in built.items()} == EXPECTED_COLUMNS


def test_incidents_export(exports):
    _, _, rows, _ = exports
    assert sorted(row["HBASE_ROW_KEY"] for row in rows["incidents"]) == [
        "payment-api#2026011110", "payment-api#2026011814"]
    row = rows["incidents"][0]
    assert row["info:start_ts"].endswith(":00:00") and "T" in row["info:start_ts"]


def test_app_status_uses_last_days_of_dataset(exports):
    config, _, rows, _ = exports
    status = {(row["HBASE_ROW_KEY"], row["state:day"]): row for row in rows["app_status"]}
    assert sorted(status) == sorted((app, day) for app in ("auth-service", "payment-api") for day in RECENT)
    for (app, day), row in status.items():
        day_end = calendar.timegm(datetime.strptime(day, "%Y-%m-%d").replace(hour=23, minute=59, second=59)
                                  .timetuple())
        assert row["HBASE_TS_KEY"] == day_end * 1000
        assert row["links:metrics_path"] == f"{config.base_path}/processed/app_daily_metrics/event_date={day}"
    assert [status[("payment-api", day)]["state:status"] for day in RECENT] == ["OK", "DEGRADED", "OK"]
    assert status[("payment-api", "2026-01-18")]["state:incident_window_count"] == 1
    assert [status[("payment-api", day)]["links:last_incident_id"] for day in RECENT] == [
        "payment-api#2026011110", "payment-api#2026011814", "payment-api#2026011814"]
    assert {status[("auth-service", day)]["links:last_incident_id"] for day in RECENT} == {""}


def test_error_requests_salted_and_server_errors_only(exports):
    _, events, rows, _ = exports
    server_errors = [row.request_id for row in events.filter("status_code >= 500").collect()]
    expected = {f"{hashlib.md5(rid.encode()).hexdigest()[:2]}#{rid}" for rid in server_errors}
    assert {row["HBASE_ROW_KEY"] for row in rows["error_requests"]} == expected
    assert len(rows["error_requests"]) == len(server_errors) == 20
    assert {row["r:environment"] for row in rows["error_requests"]} == {"prod", "preprod"}
    assert all(row["r:status_code"] >= 500 for row in rows["error_requests"])


def test_sla_breaches_recent_newest_first(exports):
    _, _, rows, _ = exports
    keys = sorted(row["HBASE_ROW_KEY"] for row in rows["sla_breaches_recent"])
    by_key = {row["HBASE_ROW_KEY"]: row for row in rows["sla_breaches_recent"]}
    assert [by_key[key]["b:event_ts"] for key in keys] == [
        "2026-01-19T09:00:00", "2026-01-19T07:00:00", "2026-01-18T08:00:00"]
    for key in keys:
        app_id, reverse_ts, _ = key.split("#")
        event_ts = datetime.strptime(by_key[key]["b:event_ts"], "%Y-%m-%dT%H:%M:%S")
        assert app_id == "payment-api"
        assert reverse_ts == str(9999999999 - calendar.timegm(event_ts.timetuple())).zfill(10)
        assert by_key[key]["b:sla_overshoot_ms"] == 750


def test_write_tsv_format(spark, tmp_path):
    df = spark.createDataFrame([("k1", None, "tab\there", 3), ("k2", "", 'say "hi"', None)],
                               "`HBASE_ROW_KEY` string, `f:a` string, `f:b` string, `f:c` int")
    io.write_tsv(df, f"file://{tmp_path}/out")
    (part,) = list((tmp_path / "out").glob("part-*"))
    assert sorted(part.read_text().splitlines()) == ["k1\t\ttab here\t3", 'k2\t\tsay "hi"\t']
