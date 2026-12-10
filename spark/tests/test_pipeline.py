"""Bout en bout : schémas de sortie, 1 fichier par partition, rejeu incrémental, échecs audités."""
import re
from pathlib import Path

import dora_pipeline_job as job
import pytest
from helpers import make_config, make_event, window_events, write_datalake

from dora_pipeline.config import STATUS_FAILED_QUALITY, STATUS_SUCCESS
from dora_pipeline.schemas import EXPECTED_HEADER, RAW_COLUMNS

DAYS = ["2025-12-31", "2026-01-14", "2026-01-15", "2026-01-16"]
RERUN_DAY = "2026-01-15"
PARTITIONED = ["processed/events", "processed/app_daily_metrics", "processed/team_daily_metrics"]
EXPORTS = ["incidents", "app_status", "error_requests", "sla_breaches_recent"]

EXPECTED_SCHEMAS = {
    "processed/events": (
        "event_id:string,event_ts:timestamp,event_hour:int,app_id:string,team_id:string,owner_team_id:string,"
        "service_name:string,environment:string,region:string,endpoint:string,event_type:string,severity:string,"
        "status_code:int,status_class:string,response_time_ms:int,bytes_in:bigint,bytes_out:bigint,"
        "request_id:string,trace_id:string,session_id:string,user_type:string,channel:string,dependency:string,"
        "deployment_id:string,build_version:string,host:string,pod_name:string,retry_count:int,"
        "error_code:string,is_sla_breach:boolean,message:string,app_name:string,criticality:string,"
        "runtime:string,tier:string,primary_region:string,is_primary_region:boolean,team_name:string,"
        "team_domain:string,team_location:string,service_audience:string,sla_ms:int,"
        "availability_target:double,rto_minutes:int,rpo_minutes:int,deployment_strategy:string,"
        "deployed_at:timestamp,is_error_4xx:boolean,is_error_5xx:boolean,is_sla_breach_calc:boolean,"
        "sla_overshoot_ms:int,latency_bucket:string,dq_flags:array<string>,dq_flag_count:int,run_id:string,"
        "processed_at:timestamp,event_date:string"
    ),
    "processed/app_daily_metrics": (
        "app_id:string,app_name:string,owner_team_id:string,criticality:string,tier:string,environment:string,"
        "event_count:bigint,success_count:bigint,error_4xx_count:bigint,error_5xx_count:bigint,"
        "error_4xx_rate:double,error_5xx_rate:double,availability_pct:double,availability_target:double,"
        "availability_target_met:boolean,sla_ms:int,sla_breach_count:bigint,sla_breach_rate:double,"
        "avg_response_time_ms:double,p50_response_time_ms:int,p95_response_time_ms:int,"
        "p99_response_time_ms:int,max_response_time_ms:int,avg_retry_count:double,total_bytes_in:bigint,"
        "total_bytes_out:bigint,dq_flagged_count:bigint,run_id:string,event_date:string"
    ),
    "processed/team_daily_metrics": (
        "team_id:string,team_name:string,team_domain:string,environment:string,app_count:bigint,"
        "event_count:bigint,error_5xx_count:bigint,error_5xx_rate:double,sla_breach_count:bigint,"
        "sla_breach_rate:double,avg_response_time_ms:double,p95_response_time_ms:int,"
        "critical_app_event_count:bigint,incident_window_count:bigint,budget_year:int,currency:string,"
        "annual_budget:bigint,run_budget:bigint,cloud_budget:bigint,compliance_budget:bigint,"
        "run_budget_ratio:double,daily_run_budget:double,run_cost_per_1k_events:double,"
        "budget_year_mismatch:boolean,run_id:string,event_date:string"
    ),
    "processed/deployment_metrics": (
        "deployment_id:string,app_id:string,build_version:string,deployment_strategy:string,"
        "deployed_at:timestamp,event_count:bigint,events_before_deployment:bigint,first_event_ts:timestamp,"
        "last_event_ts:timestamp,error_5xx_rate:double,sla_breach_rate:double,p95_response_time_ms:int,"
        "run_id:string"
    ),
    "processed/incidents": (
        "incident_id:string,app_id:string,app_name:string,owner_team_id:string,criticality:string,"
        "start_ts:timestamp,end_ts:timestamp,duration_minutes:int,window_count:int,event_count:bigint,"
        "error_5xx_count:bigint,max_error_5xx_rate:double,sla_breach_count:bigint,max_sla_breach_rate:double,"
        "trigger_type:string,severity:string,rto_minutes:int,rto_breached:boolean,status:string,"
        "incident_date:string,evidence_path:string,detected_run_id:string"
    ),
    "audit/quality_checks": (
        "rule_id:string,rule_type:string,description:string,affected_rows:bigint,total_rows:bigint,"
        "ratio:double,status:string,run_id:string"
    ),
    "audit/runs": (
        "status:string,error_message:string,yarn_application_id:string,spark_version:string,master:string,"
        "deploy_mode:string,spark_user:string,base_path:string,start_date:string,end_date:string,"
        "parameters:string,started_at:timestamp,ended_at:timestamp,duration_seconds:double,"
        "input_partition_count:int,input_files:array<string>,input_rows:bigint,valid_rows:bigint,"
        "rejected_rows:bigint,flagged_rows:bigint,reject_counts:map<string,bigint>,"
        "flag_counts:map<string,bigint>,incident_count:bigint,output_paths:map<string,string>,run_id:string"
    ),
    "audit/rejects": (
        ",".join(f"{name}:string" for name in RAW_COLUMNS)
        + ",source_file:string,partition_date:string,_corrupt_record:string,rejection_reasons:array<string>,"
        "rejection_count:int,rejected_at:timestamp,run_id:string"
    ),
}


def _local(base_uri):
    return Path(base_uri[len("file://"):])


def _files(root):
    """Fichiers de données (hors _SUCCESS et .crc) -> date de modification."""
    return {str(p.relative_to(root)): p.stat().st_mtime_ns
            for p in root.rglob("*") if p.is_file() and not p.name.startswith(("_", "."))}


def _parquet_counts(root):
    return {p.name: len(list(p.glob("*.parquet"))) for p in sorted(root.glob("event_date=*"))}


def _run(spark, config):
    return job.run_pipeline(spark, config)


def _summary(spark, base_uri, run_id):
    return spark.read.parquet(f"{base_uri}/audit/runs").filter(f"run_id = '{run_id}'").first()


def _lake_days():
    days = {}
    for day in DAYS:
        days[day] = [make_event(app, ts=f"{day}T{hour:02d}:10:00", status=status, env=env)
                     for app in ("payment-api", "auth-service", "crm-sync")
                     for hour, status, env in ((3, 200, "prod"), (9, 404, "prod"), (15, 503, "preprod"))]
    # Incident à cheval sur minuit pour payment-api (15/01 23 h et 16/01 0 h).
    days["2026-01-15"] += window_events("payment-api", "2026-01-15", 23, 10, errors=4)
    days["2026-01-16"] += window_events("payment-api", "2026-01-16", 0, 10, errors=4)
    return days


@pytest.fixture(scope="module")
def runs(spark, tmp_path_factory):
    """Run complet puis rejeu d'un seul jour ; on photographie les fichiers entre les deux."""
    base = write_datalake(tmp_path_factory.mktemp("pipeline"), _lake_days())
    root = _local(base)
    full_status = _run(spark, make_config(base, run_id="run_full"))
    before = {name: _files(root / name) for name in PARTITIONED}
    events_before = spark.read.parquet(f"{base}/processed/events").count()
    incr_status = _run(spark, make_config(base, run_id="run_incr", start_date=RERUN_DAY, end_date=RERUN_DAY))
    after = {name: _files(root / name) for name in PARTITIONED}
    return dict(base=base, root=root, full=full_status, incr=incr_status, before=before, after=after,
                events_before=events_before)


def test_full_run_summary(spark, runs):
    assert runs["full"] == STATUS_SUCCESS
    summary = _summary(spark, runs["base"], "run_full")
    assert summary.status == STATUS_SUCCESS
    assert (summary.input_rows, summary.valid_rows, summary.rejected_rows) == (4 * 9 + 20, 4 * 9 + 20, 0)
    assert summary.input_partition_count == 4 and len(summary.input_files) == 4
    assert summary.flag_counts["missing_error_code"] == 0
    assert summary.incident_count == 1
    assert set(summary.output_paths) >= {"events", "incidents", "quality_checks", "hbase_export/app_status"}
    assert summary.ended_at >= summary.started_at
    json_files = list((runs["root"] / "audit/runs_json/run_id=run_full").glob("*.json"))
    assert len(json_files) == 1 and '"status":"SUCCESS"' in json_files[0].read_text()


@pytest.mark.parametrize("dataset", sorted(set(EXPECTED_SCHEMAS) - {"audit/rejects"}))
def test_output_schemas(spark, runs, dataset):
    schema = spark.read.parquet(f"{runs['base']}/{dataset}").schema.simpleString()
    assert schema == f"struct<{EXPECTED_SCHEMAS[dataset]}>"


@pytest.mark.parametrize("dataset", PARTITIONED)
def test_one_parquet_file_per_event_date(runs, dataset):
    counts = _parquet_counts(runs["root"] / dataset)
    assert counts == {f"event_date={day}": 1 for day in DAYS}


def test_single_file_outputs(runs):
    root = runs["root"]
    for name in ("processed/incidents", "processed/deployment_metrics"):
        assert len(list((root / name).glob("*.parquet"))) == 1, name
    for name in EXPORTS:
        assert len(list((root / "processed/hbase_export" / name).glob("part-*"))) == 1, name


def test_team_metrics_budget_and_incident_windows(spark, runs):
    team = spark.read.parquet(f"{runs['base']}/processed/team_daily_metrics").filter(
        "team_id = 'team_payments' AND environment = 'prod'")
    by_day = {row.event_date: row for row in team.collect()}
    assert by_day["2025-12-31"].budget_year_mismatch is True
    assert by_day["2026-01-15"].budget_year_mismatch is False
    assert by_day["2026-01-15"].budget_year == 2026
    assert by_day["2026-01-15"].incident_window_count == 1
    assert by_day["2026-01-14"].incident_window_count == 0


def test_incremental_rerun_replaces_only_its_date(spark, runs):
    assert runs["incr"] == STATUS_SUCCESS
    for dataset in PARTITIONED:
        before, after = runs["before"][dataset], runs["after"][dataset]
        untouched = {path: mtime for path, mtime in before.items() if RERUN_DAY not in path}
        assert {path: after[path] for path in untouched} == untouched, dataset
        rerun_files = [path for path in after if RERUN_DAY in path]
        assert len(rerun_files) == 1 and rerun_files[0] not in before, dataset
    assert spark.read.parquet(f"{runs['base']}/processed/events").count() == runs["events_before"]


def test_incremental_run_is_audited_and_incidents_stay_global(spark, runs):
    summary = _summary(spark, runs["base"], "run_incr")
    assert (summary.start_date, summary.end_date, summary.input_partition_count) == (RERUN_DAY, RERUN_DAY, 1)
    run_ids = {row.run_id for row in spark.read.parquet(f"{runs['base']}/audit/runs").collect()}
    assert run_ids == {"run_full", "run_incr"}
    (incident,) = spark.read.parquet(f"{runs['base']}/processed/incidents").collect()
    assert (incident.incident_id, incident.window_count) == ("payment-api#2026011523", 2)
    assert incident.detected_run_id == "run_incr"


def test_header_drift_fails_and_is_audited(spark, tmp_path):
    drifted = EXPECTED_HEADER.replace("response_time_ms", "latency_ms")
    base = write_datalake(tmp_path, {RERUN_DAY: [make_event()]}, headers={RERUN_DAY: drifted})
    with pytest.raises(ValueError, match="schema drift"):
        _run(spark, make_config(base, run_id="run_drift"))
    summary = _summary(spark, base, "run_drift")
    assert summary.status == "FAILED"
    assert "schema drift" in summary.error_message
    assert list((tmp_path / "audit/runs_json/run_id=run_drift").glob("*.json"))
    assert not (tmp_path / "processed").exists()


def test_reference_header_drift_fails_and_is_audited(spark, tmp_path):
    base = write_datalake(tmp_path, {RERUN_DAY: [make_event()]})
    reference = tmp_path / "reference/sla_contracts/sla_contracts.csv"
    reference.write_text(reference.read_text().replace("sla_ms", "latency_ms", 1))
    with pytest.raises(Exception, match="CSV header does not conform to the schema"):
        _run(spark, make_config(base, run_id="run_ref_drift"))
    summary = _summary(spark, base, "run_ref_drift")
    assert summary.status == "FAILED" and "latency_ms" in summary.error_message


def test_reject_ratio_above_threshold_stops_before_processed(spark, tmp_path):
    rows = [make_event(ts=f"{RERUN_DAY}T0{hour}:00:00") for hour in range(3)]
    rows += [make_event(ts=f"{RERUN_DAY}T05:00:00", status_code="abc"), "broken,row"]
    base = write_datalake(tmp_path, {RERUN_DAY: rows})
    status = _run(spark, make_config(base, run_id="run_bad"))
    assert status == STATUS_FAILED_QUALITY
    assert job.EXIT_CODES[status] == 2
    assert not (tmp_path / "processed").exists()
    rejects = spark.read.parquet(f"{base}/audit/rejects")
    assert rejects.schema.simpleString() == f"struct<{EXPECTED_SCHEMAS['audit/rejects']}>"
    assert sorted(row.rejection_reasons[0] for row in rejects.collect()) == ["invalid_status_code", "malformed_row"]
    checks = {row.rule_id: row for row in spark.read.parquet(f"{base}/audit/quality_checks").collect()}
    assert (checks["reject_ratio"].status, checks["reject_ratio"].ratio) == ("FAIL", 0.4)
    summary = _summary(spark, base, "run_bad")
    assert (summary.status, summary.rejected_rows) == (STATUS_FAILED_QUALITY, 2)


def test_cli_arguments():
    args = job.parse_args(["--base-path", "/user/hadoop/datalake/", "--start-date", "2026-01-15"])
    config = job.config_from_args(args)
    assert config.base_path == "/user/hadoop/datalake"
    assert (config.start_date, config.end_date, config.max_reject_ratio, config.recent_days) == (
        "2026-01-15", None, 0.05, 7)
    assert re.match(r"^run_\d{8}T\d{6}Z$", config.run_id)
    for bad in (["--start-date", "15/01/2026"], ["--start-date", "2026-01-16", "--end-date", "2026-01-15"],
                ["--run-id", "../evil"], ["--max-reject-ratio", "1.5"], ["--recent-days", "0"]):
        with pytest.raises(SystemExit):
            job.parse_args(["--base-path", "/x"] + bad)
