"""Schémas explicites : logs bruts (tout en STRING), référentiels typés, sorties d'audit."""
from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    IntegerType,
    LongType,
    MapType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

RAW_COLUMNS = [
    "event_id", "event_ts", "event_date", "event_hour", "app_id", "team_id", "service_name",
    "environment", "region", "endpoint", "event_type", "severity", "status_code",
    "response_time_ms", "bytes_in", "bytes_out", "request_id", "trace_id", "session_id",
    "user_type", "channel", "dependency", "deployment_id", "build_version", "host", "pod_name",
    "retry_count", "error_code", "is_sla_breach", "message",
]
EXPECTED_HEADER = ",".join(RAW_COLUMNS)
CORRUPT_RECORD_COLUMN = "_corrupt_record"

# Lecture brute : tout en STRING pour garder la valeur d'origine et typer ensuite explicitement.
RAW_LOG_SCHEMA = StructType(
    [StructField(name, StringType(), True) for name in RAW_COLUMNS]
    + [StructField(CORRUPT_RECORD_COLUMN, StringType(), True)]
)

MANDATORY_COLUMNS = [
    "event_id", "event_ts", "event_date", "app_id", "environment", "status_code",
    "response_time_ms", "request_id",
]
# Colonnes typées, dans l'ordre des motifs invalid_<colonne>.
TYPED_COLUMNS = [
    "event_ts", "event_date", "event_hour", "status_code", "response_time_ms", "bytes_in",
    "bytes_out", "retry_count", "is_sla_breach",
]
INT_COLUMNS = ("event_hour", "status_code", "response_time_ms", "retry_count")
BIGINT_COLUMNS = ("bytes_in", "bytes_out")

TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ss"
DATE_FORMAT = "yyyy-MM-dd"


def _strings(*names):
    return [StructField(name, StringType(), True) for name in names]


REFERENCE_SCHEMAS = {
    "applications": StructType(
        _strings("app_id", "app_name", "team_id", "criticality", "runtime", "tier", "primary_region")
    ),
    "teams": StructType(_strings("team_id", "team_name", "domain", "location")),
    "team_budgets": StructType(
        _strings("team_id")
        + [StructField("budget_year", IntegerType(), True)]
        + _strings("currency")
        + [StructField(name, LongType(), True)
           for name in ("annual_budget", "cloud_budget", "run_budget", "compliance_budget")]
        + [StructField("run_budget_ratio", DoubleType(), True)]
        + _strings("budget_domain")
    ),
    "services": StructType(_strings("service_name", "app_id", "endpoint", "audience", "criticality")),
    "sla_contracts": StructType(
        _strings("app_id")
        + [
            StructField("sla_ms", IntegerType(), True),
            StructField("availability_target", DoubleType(), True),
            StructField("rto_minutes", IntegerType(), True),
            StructField("rpo_minutes", IntegerType(), True),
        ]
    ),
    # deployed_at reste STRING à la lecture (comme dans Hive) et est converti dans transforms.
    "deployments": StructType(
        _strings("deployment_id", "app_id", "build_version", "deployed_at", "strategy")
    ),
}

QUALITY_CHECKS_SCHEMA = StructType([
    StructField("rule_id", StringType(), False),
    StructField("rule_type", StringType(), False),
    StructField("description", StringType(), True),
    StructField("affected_rows", LongType(), True),
    StructField("total_rows", LongType(), True),
    StructField("ratio", DoubleType(), True),
    StructField("status", StringType(), False),
])

RUN_SUMMARY_SCHEMA = StructType([
    StructField("run_id", StringType(), False),
    StructField("status", StringType(), False),
    StructField("error_message", StringType(), True),
    StructField("yarn_application_id", StringType(), True),
    StructField("spark_version", StringType(), True),
    StructField("master", StringType(), True),
    StructField("deploy_mode", StringType(), True),
    StructField("spark_user", StringType(), True),
    StructField("base_path", StringType(), True),
    StructField("start_date", StringType(), True),
    StructField("end_date", StringType(), True),
    StructField("parameters", StringType(), True),
    StructField("started_at", TimestampType(), True),
    StructField("ended_at", TimestampType(), True),
    StructField("duration_seconds", DoubleType(), True),
    StructField("input_partition_count", IntegerType(), True),
    StructField("input_files", ArrayType(StringType()), True),
    StructField("input_rows", LongType(), True),
    StructField("valid_rows", LongType(), True),
    StructField("rejected_rows", LongType(), True),
    StructField("flagged_rows", LongType(), True),
    StructField("reject_counts", MapType(StringType(), LongType()), True),
    StructField("flag_counts", MapType(StringType(), LongType()), True),
    StructField("incident_count", LongType(), True),
    StructField("output_paths", MapType(StringType(), StringType()), True),
])
