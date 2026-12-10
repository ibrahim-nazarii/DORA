"""Typage, motifs de rejet (cumulés, ordonnés), signalements, doublons et contrôles qualité."""
from datetime import datetime

import pytest
from helpers import csv_line, make_config, make_event, write_datalake

from dora_pipeline import io, quality, transforms
from dora_pipeline.schemas import EXPECTED_HEADER, RAW_COLUMNS

DAY = "2026-01-15"
NEXT_DAY = "2026-01-16"


def _tagged(tag, **kwargs):
    """Événement du jour DAY dont le message sert d'étiquette de test."""
    kwargs.setdefault("ts", f"{DAY}T10:00:00")
    return make_event(message=tag, **kwargs)


REJECT_CASES = {
    "missing_event_id": ({"event_id": ""}, ["missing_event_id"]),
    "missing_event_ts": ({"event_ts": ""}, ["missing_event_ts"]),
    "missing_event_date": ({"event_date": "  "}, ["missing_event_date"]),
    "missing_app_id": ({"app_id": ""}, ["missing_app_id"]),
    "missing_environment": ({"environment": ""}, ["missing_environment"]),
    "missing_status_code": ({"status_code": ""}, ["missing_status_code"]),
    "missing_response_time_ms": ({"response_time_ms": ""}, ["missing_response_time_ms"]),
    "missing_request_id": ({"request_id": ""}, ["missing_request_id"]),
    "invalid_event_ts": ({"event_ts": "2026-1-15T10:00:00"}, ["invalid_event_ts"]),
    "invalid_event_date": ({"event_date": "2026-02-30"}, ["invalid_event_date", "partition_date_mismatch"]),
    "invalid_event_hour": ({"event_hour": "ten"}, ["invalid_event_hour"]),
    "invalid_status_code": ({"status_code": "abc"}, ["invalid_status_code"]),
    "invalid_response_time_ms": ({"response_time_ms": "12.5"}, ["invalid_response_time_ms"]),
    "invalid_bytes_in": ({"bytes_in": "1e3"}, ["invalid_bytes_in"]),
    "invalid_bytes_out": ({"bytes_out": "99999999999999999999"}, ["invalid_bytes_out"]),
    "invalid_retry_count": ({"retry_count": "two"}, ["invalid_retry_count"]),
    "invalid_is_sla_breach": ({"is_sla_breach": "yes"}, ["invalid_is_sla_breach"]),
    "invalid_status_code_range": ({"status_code": "700"}, ["invalid_status_code_range"]),
    "negative_response_time": ({"response_time_ms": "-5"}, ["negative_response_time"]),
    "negative_bytes": ({"bytes_out": "-1"}, ["negative_bytes"]),
    "negative_retry_count": ({"retry_count": "-1"}, ["negative_retry_count"]),
    "invalid_event_hour_range": ({"event_hour": "24"}, ["invalid_event_hour_range"]),
    "invalid_environment": ({"environment": "dev"}, ["invalid_environment"]),
    "invalid_severity": ({"severity": "FATAL"}, ["invalid_severity"]),
    "unknown_app_id": ({"app_id": "ghost-api"}, ["unknown_app_id"]),
    "event_ts_date_mismatch": ({"event_ts": "2026-01-14T23:59:00"}, ["event_ts_date_mismatch"]),
    "accumulated": (
        {"status_code": "abc", "retry_count": "-2", "environment": "dev", "app_id": "ghost-api"},
        ["invalid_status_code", "negative_retry_count", "invalid_environment", "unknown_app_id"],
    ),
}

FLAG_CASES = {
    "team_id_mismatch": (dict(team_id="team_risk"), {}),
    "unknown_deployment_id": (dict(deployment_id="dep-ghost-001"), {}),
    "deployment_app_mismatch": (dict(deployment_id="dep-auth-service-001", build_version="v1.2.8"), {}),
    "build_version_mismatch": (dict(build_version="v9.9.9"), {}),
    "event_before_deployment": ({}, dict(deployment_index=3)),  # déployé le 2026-01-20
    "endpoint_mismatch": (dict(endpoint="/other"), {}),
    "severity_status_mismatch": (dict(severity="INFO"), dict(status=500)),
    "sla_flag_inconsistent": (dict(is_sla_breach="true"), dict(rt=10)),
    "missing_error_code": (dict(error_code=""), dict(status=404)),
    "event_hour_mismatch": (dict(event_hour="11"), {}),
}

SHORT_ROW = f"short-row-id,{DAY}T10:00:00,{DAY}"
SHORT_ROW_REASONS = [
    "malformed_row", "missing_app_id", "missing_environment", "missing_status_code",
    "missing_response_time_ms", "missing_request_id",
]


@pytest.fixture(scope="module")
def validated(spark, tmp_path_factory):
    day_rows = [_tagged("valid_ok"), _tagged("valid_5xx", status=503, rt=5000),
                _tagged("trimmed", environment=" prod ", app_id=" payment-api ")]
    day_rows += [_tagged(tag, **overrides) for tag, (overrides, _) in REJECT_CASES.items()]
    day_rows += [_tagged(tag, **dict(kwargs, **raw)) for tag, (raw, kwargs) in FLAG_CASES.items()]
    day_rows.append(make_event(ts=f"{NEXT_DAY}T10:00:00", message="partition_date_mismatch"))
    day_rows.append(csv_line(_tagged("extra_column")) + ",overflow")
    day_rows.append(SHORT_ROW)
    # Doublons : la ligne la plus ancienne est conservée, quel que soit l'ordre du fichier.
    day_rows.append(_tagged("dup_late", ts=f"{DAY}T12:00:00", event_id="dup-1"))
    day_rows.append(_tagged("dup_first", ts=f"{DAY}T08:00:00", event_id="dup-1"))
    exact_copy = csv_line(_tagged("dup_exact", event_id="dup-2"))
    day_rows += [exact_copy, exact_copy]
    next_rows = [make_event(ts=f"{NEXT_DAY}T07:00:00", event_id="dup-1", message="dup_other_day"),
                 make_event(ts=f"{NEXT_DAY}T09:00:00", message="next_day_ok")]

    base = write_datalake(tmp_path_factory.mktemp("quality"), {DAY: day_rows, NEXT_DAY: next_rows})
    config = make_config(base)
    lookups = transforms.prepare_lookups(io.read_references(spark, config))
    df = quality.validate(transforms.enrich_events(quality.type_columns(io.read_raw_logs(spark, config)), lookups))
    return df.cache()


def _rows_by_message(df):
    rows = {}
    for row in df.collect():
        rows.setdefault(row.message, []).append(row)
    return rows


@pytest.fixture(scope="module")
def by_message(validated):
    return _rows_by_message(validated)


@pytest.mark.parametrize("tag", sorted(REJECT_CASES))
def test_each_reject_reason(by_message, tag):
    (row,) = by_message[tag]
    assert row.rejection_reasons == REJECT_CASES[tag][1]


def test_partition_date_mismatch(by_message):
    (row,) = by_message["partition_date_mismatch"]
    assert row.rejection_reasons == ["partition_date_mismatch"]
    assert row.partition_date == DAY


def test_malformed_rows(validated, by_message):
    (extra,) = by_message["extra_column"]
    assert extra.rejection_reasons == ["malformed_row"]
    (short,) = [r for r in validated.collect() if r.event_id == "short-row-id"]
    assert short.rejection_reasons == SHORT_ROW_REASONS
    assert short._corrupt_record == SHORT_ROW


def test_duplicates_keep_earliest_occurrence(by_message):
    assert by_message["dup_first"][0].rejection_reasons == []
    assert by_message["dup_late"][0].rejection_reasons == ["duplicate_event_id"]
    assert by_message["dup_other_day"][0].rejection_reasons == ["duplicate_event_id"]
    exact = sorted(row.rejection_reasons for row in by_message["dup_exact"])
    assert exact == [[], ["duplicate_event_id"]]


@pytest.mark.parametrize("flag", sorted(FLAG_CASES))
def test_each_flag(by_message, flag):
    (row,) = by_message[flag]
    assert row.rejection_reasons == []
    assert row.dq_flags == [flag]
    assert row.dq_flag_count == 1


def test_valid_rows_have_no_reason_nor_flag(by_message):
    for tag in ("valid_ok", "valid_5xx", "trimmed", "next_day_ok"):
        (row,) = by_message[tag]
        assert (row.rejection_reasons, row.dq_flags) == ([], []), tag


def test_typing_and_cleaning(by_message):
    (row,) = by_message["valid_ok"]
    assert row.event_ts == datetime(2026, 1, 15, 10, 0, 0)
    assert (row.event_hour, row.status_code, row.response_time_ms, row.retry_count) == (10, 200, 125, 0)
    assert (row.bytes_in, row.bytes_out) == (1000, 2000)
    assert row.is_sla_breach is False
    assert row.error_code is None  # chaîne vide -> NULL
    assert by_message["missing_error_code"][0].error_code is None
    (trimmed,) = by_message["trimmed"]
    assert (trimmed.environment, trimmed.app_id, trimmed.app_name) == ("prod", "payment-api", "Payment API")


def test_events_output_types(validated):
    events = transforms.events_output(validated.filter(~quality.is_rejected()), "run_test")
    types = dict(events.dtypes)
    expected = {
        "event_ts": "timestamp", "event_hour": "int", "status_code": "int", "response_time_ms": "int",
        "bytes_in": "bigint", "bytes_out": "bigint", "retry_count": "int", "is_sla_breach": "boolean",
        "error_code": "string", "deployed_at": "timestamp", "sla_ms": "int", "availability_target": "double",
        "dq_flags": "array<string>", "dq_flag_count": "int", "event_date": "string",
    }
    assert {name: types[name] for name in expected} == expected
    assert events.columns[-1] == "event_date"


def test_rejects_keep_original_values(validated):
    rejects = quality.rejects_output(validated)
    assert rejects.columns == RAW_COLUMNS + [
        "source_file", "partition_date", "_corrupt_record", "rejection_reasons", "rejection_count", "rejected_at"]
    assert all(dtype == "string" for _, dtype in rejects.dtypes[:len(RAW_COLUMNS)])
    rows = {row.message: row for row in rejects.collect() if row.message}
    assert rows["invalid_status_code"].status_code == "abc"
    assert rows["accumulated"].rejection_count == 4
    assert rows["accumulated"].source_file.endswith("day=15/application_logs.csv")


def test_stats_and_checks(validated):
    stats = quality.collect_stats(validated)
    assert stats.reject_counts["malformed_row"] == 2
    assert stats.reject_counts["duplicate_event_id"] == 3
    assert stats.reject_counts["unknown_app_id"] == 2
    assert all(stats.flag_counts[flag] == 1 for flag in FLAG_CASES)
    assert stats.input_rows == stats.valid_rows + stats.rejected_rows
    assert stats.flagged_rows == len(FLAG_CASES)
    # 3 valides + cas REJECT + cas FLAG + partition, colonne en trop, ligne courte, 2+2 doublons.
    assert stats.rows_per_day == {DAY: 3 + len(REJECT_CASES) + len(FLAG_CASES) + 7, NEXT_DAY: 2}


def test_raw_read_prunes_partitions(spark, tmp_path):
    base = write_datalake(tmp_path, {DAY: [make_event()], NEXT_DAY: [make_event(ts=f"{NEXT_DAY}T01:00:00")]})
    raw = io.read_raw_logs(spark, make_config(base, start_date=NEXT_DAY, end_date=NEXT_DAY))
    plan = raw._jdf.queryExecution().executedPlan().toString()
    partition_filters = plan.split("PartitionFilters: [", 1)[1].split("]", 1)[0]
    assert "concat_ws" in partition_filters
    assert [row.partition_date for row in raw.select("partition_date").collect()] == [NEXT_DAY]


def test_header_report_detects_drift(spark, tmp_path):
    drifted = EXPECTED_HEADER.replace("status_code", "http_status")
    base = write_datalake(tmp_path, {DAY: [make_event()], NEXT_DAY: [make_event(ts=f"{NEXT_DAY}T01:00:00")]},
                          headers={NEXT_DAY: drifted})
    report = io.inspect_raw_headers(spark, make_config(base))
    assert len(report.files) == 2
    assert report.partition_dates == [DAY, NEXT_DAY]
    (bad_file,) = report.nonconforming
    assert "day=16" in bad_file and report.nonconforming[bad_file] == [drifted]


def _copied_day(rows, day):
    """Même contenu à une autre date : nouveaux identifiants, même heure de la journée."""
    return [make_event(**dict(row, event_id=f"copy-{index}", request_id=f"req-copy-{index}",
                              event_ts=day + row["event_ts"][10:], event_date=day))
            for index, row in enumerate(rows)]


def test_quality_checks_fingerprint_and_partitions(spark, tmp_path):
    original = [make_event(ts="2026-01-12T08:15:00"), make_event("auth-service", ts="2026-01-12T09:30:00")]
    days = {
        "2026-01-12": original,
        "2026-01-13": _copied_day(original, "2026-01-13"),
        "2026-01-15": [make_event(ts="2026-01-15T11:00:00")],
    }
    base = write_datalake(tmp_path, days)
    config = make_config(base, start_date="2026-01-12", end_date="2026-01-15")
    lookups = transforms.prepare_lookups(io.read_references(spark, config))
    df = quality.validate(transforms.enrich_events(quality.type_columns(io.read_raw_logs(spark, config)), lookups))
    checks = {row[0]: row for row in quality.build_quality_checks(
        quality.collect_stats(df), io.inspect_raw_headers(spark, config), config)}
    assert checks["day_content_fingerprint"][3:5] == (1, 3)
    assert checks["day_content_fingerprint"][6] == "WARN"
    assert checks["expected_partitions"][3:5] == (3, 4)
    assert checks["expected_partitions"][6] == "WARN"
    assert checks["rows_per_partition"][3:5] == (1, 2)
    assert checks["header_conformity"][6] == "OK"
    assert checks["reject_ratio"][6] == "OK"
    assert [row[1] for row in checks.values()].count("REJECT") == len(quality.reject_rules())
