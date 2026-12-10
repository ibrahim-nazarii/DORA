"""Typage explicite, règles REJECT/FLAG, statistiques et contrôles qualité d'une exécution."""
from collections import namedtuple
from datetime import date
from typing import Dict, List

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from dora_pipeline.config import PipelineConfig
from dora_pipeline.io import HeaderReport
from dora_pipeline.schemas import (
    BIGINT_COLUMNS,
    CORRUPT_RECORD_COLUMN,
    DATE_FORMAT,
    INT_COLUMNS,
    MANDATORY_COLUMNS,
    QUALITY_CHECKS_SCHEMA,
    RAW_COLUMNS,
    TIMESTAMP_FORMAT,
    TYPED_COLUMNS,
)

Rule = namedtuple("Rule", "name description condition")

QualityStats = namedtuple(
    "QualityStats",
    "input_rows valid_rows rejected_rows flagged_rows reject_counts flag_counts rows_per_day fingerprints",
)

VALID_ENVIRONMENTS = ("prod", "preprod")
VALID_SEVERITIES = ("INFO", "WARN", "ERROR")
# Empreinte journalière : on ignore les identifiants et la date pour détecter les jours recopiés.
FINGERPRINT_EXCLUDED = ("event_id", "request_id", "event_date", "event_ts")
# Volume d'un jour jugé suspect sous cette fraction du jour le plus volumineux.
MIN_DAY_VOLUME_RATIO = 0.5
_HELPER_COLUMNS = (
    "_dup_rank", "_app_found", "_service_found", "_deployment_found",
    "deployment_app_id", "deployment_build_version", "event_date_parsed",
)
_INTEGER_PATTERN = r"^[+-]?[0-9]+$"


# --------------------------------------------------------------------------- typage


def _clean(name: str) -> Column:
    """Valeur brute sans espaces de bord ; chaîne vide -> NULL."""
    trimmed = F.trim(F.col(name))
    return F.when(trimmed != "", trimmed)


def _typed(name: str) -> Column:
    value = _clean(name)
    if name == "event_ts":
        return F.to_timestamp(value, TIMESTAMP_FORMAT)
    if name in INT_COLUMNS or name in BIGINT_COLUMNS:
        # Entier strict : "12.5" ou "1e3" sont invalides (un simple cast tronquerait).
        target = "int" if name in INT_COLUMNS else "bigint"
        return F.when(value.rlike(_INTEGER_PATTERN), value.cast(target))
    if name == "is_sla_breach":
        lowered = F.lower(value)
        return F.when(lowered == "true", F.lit(True)).when(lowered == "false", F.lit(False))
    return value


def _first_occurrence_window():
    """Première occurrence d'un event_id : event_ts le plus ancien, puis source_file, request_id."""
    return Window.partitionBy(_clean("event_id")).orderBy(
        F.to_timestamp(_clean("event_ts"), TIMESTAMP_FORMAT).asc_nulls_last(),
        F.col("source_file").asc_nulls_last(),
        _clean("request_id").asc_nulls_last(),
    )


def type_columns(raw: DataFrame) -> DataFrame:
    """Colonnes typées sous leur nom final ; les valeurs d'origine restent dans la structure _raw."""
    ranked = raw.withColumn("_dup_rank", F.row_number().over(_first_occurrence_window()))
    return ranked.select(
        F.struct(*RAW_COLUMNS).alias("_raw"),
        *[_typed(name).alias(name) for name in RAW_COLUMNS],
        F.to_date(_clean("event_date"), DATE_FORMAT).alias("event_date_parsed"),
        CORRUPT_RECORD_COLUMN,
        "source_file",
        "partition_date",
        "_dup_rank",
    )


# --------------------------------------------------------------------------- règles


def _blank_raw(name: str) -> Column:
    trimmed = F.trim(F.col(f"_raw.{name}"))
    return F.coalesce(trimmed == "", F.lit(True))


def _typed_value(name: str) -> Column:
    return F.col("event_date_parsed") if name == "event_date" else F.col(name)


def reject_rules() -> List[Rule]:
    """Règles de rejet dans l'ordre du contrat ; une ligne cumule tous ses motifs."""
    c = F.col
    rules = [Rule("malformed_row", "Ligne mal formée : nombre de colonnes différent de 30",
                  c(CORRUPT_RECORD_COLUMN).isNotNull())]
    rules += [Rule(f"missing_{name}", f"Champ obligatoire {name} vide ou absent", _blank_raw(name))
              for name in MANDATORY_COLUMNS]
    rules += [Rule(f"invalid_{name}", f"Valeur de {name} non convertible dans le type attendu",
                   ~_blank_raw(name) & _typed_value(name).isNull())
              for name in TYPED_COLUMNS]
    rules += [
        Rule("invalid_status_code_range", "status_code hors de l'intervalle 100-599",
             ~c("status_code").between(100, 599)),
        Rule("negative_response_time", "response_time_ms négatif", c("response_time_ms") < 0),
        Rule("negative_bytes", "bytes_in ou bytes_out négatif", (c("bytes_in") < 0) | (c("bytes_out") < 0)),
        Rule("negative_retry_count", "retry_count négatif", c("retry_count") < 0),
        Rule("invalid_event_hour_range", "event_hour hors de l'intervalle 0-23",
             ~c("event_hour").between(0, 23)),
        Rule("invalid_environment", "environment différent de prod/preprod",
             ~c("environment").isin(*VALID_ENVIRONMENTS)),
        Rule("invalid_severity", "severity renseignée mais différente de INFO/WARN/ERROR",
             ~c("severity").isin(*VALID_SEVERITIES)),
        Rule("unknown_app_id", "app_id absent du référentiel applications",
             c("app_id").isNotNull() & c("_app_found").isNull()),
        Rule("partition_date_mismatch", "event_date différente de la partition year/month/day",
             c("event_date") != c("partition_date")),
        Rule("event_ts_date_mismatch", "Date de event_ts différente de event_date",
             F.to_date(c("event_ts")) != c("event_date_parsed")),
        Rule("duplicate_event_id",
             "event_id déjà présent (première occurrence conservée : event_ts, source_file, request_id)",
             c("event_id").isNotNull() & (c("_dup_rank") > 1)),
    ]
    return rules


def _expected_severity() -> Column:
    status = F.col("status_code")
    return F.when(status >= 500, "ERROR").when(status >= 400, "WARN").otherwise("INFO")


def flag_rules() -> List[Rule]:
    """Anomalies signalées sans rejet (la ligne reste exploitable)."""
    c = F.col
    deployment_found = c("_deployment_found")
    return [
        Rule("team_id_mismatch", "team_id du log différent de l'équipe du référentiel (owner_team_id retenu)",
             ~c("team_id").eqNullSafe(c("owner_team_id"))),
        Rule("unknown_deployment_id", "deployment_id absent du référentiel deployments",
             deployment_found.isNull()),
        Rule("deployment_app_mismatch", "Le déploiement référencé appartient à une autre application",
             deployment_found & (c("deployment_app_id") != c("app_id"))),
        Rule("build_version_mismatch", "build_version différente de celle du déploiement",
             deployment_found & ~c("build_version").eqNullSafe(c("deployment_build_version"))),
        Rule("event_before_deployment", "Événement antérieur à la date du déploiement référencé",
             c("event_ts") < c("deployed_at")),
        Rule("endpoint_mismatch", "service_name/endpoint absents du référentiel services pour l'application",
             c("_service_found").isNull()),
        Rule("severity_status_mismatch", "severity incohérente avec status_code (ERROR>=500, WARN 4xx, INFO sinon)",
             ~c("severity").eqNullSafe(_expected_severity())),
        Rule("sla_flag_inconsistent", "is_sla_breach différent du recalcul response_time_ms > sla_ms",
             ~c("is_sla_breach").eqNullSafe(c("is_sla_breach_calc"))),
        Rule("missing_error_code", "error_code vide alors que status_code >= 400",
             (c("status_code") >= 400) & c("error_code").isNull()),
        Rule("event_hour_mismatch", "event_hour différente de l'heure de event_ts",
             ~c("event_hour").eqNullSafe(F.hour(c("event_ts")))),
    ]


def _matching_names(rules: List[Rule]) -> Column:
    labels = F.array(*[F.when(rule.condition, F.lit(rule.name)) for rule in rules])
    return F.filter(labels, lambda label: label.isNotNull())


def validate(enriched: DataFrame) -> DataFrame:
    """Ajoute rejection_reasons et dq_flags ; _raw n'est conservé que pour les lignes rejetées."""
    return (
        enriched
        .withColumn("rejection_reasons", _matching_names(reject_rules()))
        .withColumn("dq_flags", _matching_names(flag_rules()))
        .withColumn("dq_flag_count", F.size("dq_flags"))
        .withColumn("_raw", F.when(F.size("rejection_reasons") > 0, F.col("_raw")))
        .drop(*_HELPER_COLUMNS)
    )


def is_rejected() -> Column:
    return F.size("rejection_reasons") > 0


def rejects_output(validated: DataFrame) -> DataFrame:
    """Lignes rejetées avec leurs valeurs d'origine (STRING) et la liste des motifs."""
    return validated.filter(is_rejected()).select(
        "_raw.*",
        "source_file",
        "partition_date",
        CORRUPT_RECORD_COLUMN,
        "rejection_reasons",
        F.size("rejection_reasons").alias("rejection_count"),
        F.current_timestamp().alias("rejected_at"),
    )


# --------------------------------------------------------------------------- statistiques


def _day_fingerprint() -> Column:
    """Somme (modulo 2^64) des xxhash64 des lignes : indépendante de l'ordre, heure seule pour event_ts."""
    columns = [F.date_format("event_ts", "HH:mm:ss")]
    columns += [F.col(name) for name in RAW_COLUMNS if name not in FINGERPRINT_EXCLUDED]
    return F.sum(F.xxhash64(*columns))


def collect_stats(validated: DataFrame) -> QualityStats:
    """Deux agrégations sur le DataFrame validé (persisté) : compteurs globaux et par jour."""
    rejects, flags = reject_rules(), flag_rules()
    valid = ~is_rejected()
    totals = validated.agg(
        F.count(F.lit(1)).alias("input_rows"),
        F.count(F.when(valid, 1)).alias("valid_rows"),
        F.count(F.when(valid & (F.col("dq_flag_count") > 0), 1)).alias("flagged_rows"),
        *[F.count(F.when(F.array_contains("rejection_reasons", r.name), 1)).alias(f"r_{r.name}")
          for r in rejects],
        *[F.count(F.when(valid & F.array_contains("dq_flags", r.name), 1)).alias(f"f_{r.name}")
          for r in flags],
    ).first()
    per_day = (
        validated.groupBy("partition_date")
        .agg(F.count(F.lit(1)).alias("rows"), _day_fingerprint().alias("fingerprint"))
        .collect()
    )
    return QualityStats(
        input_rows=totals["input_rows"],
        valid_rows=totals["valid_rows"],
        rejected_rows=totals["input_rows"] - totals["valid_rows"],
        flagged_rows=totals["flagged_rows"],
        reject_counts={r.name: totals[f"r_{r.name}"] for r in rejects},
        flag_counts={r.name: totals[f"f_{r.name}"] for r in flags},
        rows_per_day={row.partition_date: row.rows for row in per_day},
        fingerprints={row.partition_date: row.fingerprint for row in per_day},
    )


def reject_ratio(stats: QualityStats) -> float:
    return stats.rejected_rows / stats.input_rows if stats.input_rows else 0.0


# --------------------------------------------------------------------------- contrôles


def _ratio(affected: int, total: int):
    return float(affected) / total if total else None


def _check(rule_id, rule_type, description, affected, total, status):
    return (rule_id, rule_type, description, affected, total, _ratio(affected, total), status)


def _warn_if(condition: bool) -> str:
    return "WARN" if condition else "OK"


def _expected_day_count(found_dates: List[str], config: PipelineConfig) -> int:
    first = date.fromisoformat(config.start_date or min(found_dates))
    last = date.fromisoformat(config.end_date or max(found_dates))
    return (last - first).days + 1


def _fingerprint_check(fingerprints: Dict[str, int]):
    days = len(fingerprints)
    distinct = len(set(fingerprints.values()))
    repeated = days - distinct
    description = (
        "Jours dont le contenu (hors event_id, request_id, dates) reproduit celui d'un autre jour ; "
        f"{distinct} contenus distincts pour {days} jours"
    )
    return _check("day_content_fingerprint", "CHECK", description, repeated, days, _warn_if(repeated > 0))


def build_quality_checks(stats: QualityStats, headers: HeaderReport, config: PipelineConfig) -> List[tuple]:
    """Une ligne par motif de rejet, par signalement et par contrôle global (schéma QUALITY_CHECKS_SCHEMA)."""
    rows = [
        _check(r.name, "REJECT", r.description, stats.reject_counts[r.name], stats.input_rows,
               _warn_if(stats.reject_counts[r.name] > 0))
        for r in reject_rules()
    ]
    rows += [
        _check(r.name, "FLAG", r.description, stats.flag_counts[r.name], stats.valid_rows,
               _warn_if(stats.flag_counts[r.name] > 0))
        for r in flag_rules()
    ]
    bad_files = len(headers.nonconforming)
    rows.append(_check("header_conformity", "CHECK", "Fichiers dont l'en-tête diffère de l'en-tête attendu",
                       bad_files, len(headers.files), "FAIL" if bad_files else "OK"))
    found, expected = len(headers.partition_dates), _expected_day_count(headers.partition_dates, config)
    rows.append(_check("expected_partitions", "CHECK",
                       "Jours trouvés (affected_rows) / jours attendus sur la période (total_rows)",
                       found, expected, _warn_if(found < expected)))
    smallest, largest = min(stats.rows_per_day.values()), max(stats.rows_per_day.values())
    rows.append(_check("rows_per_partition", "CHECK",
                       "Lignes par jour : minimum (affected_rows) et maximum (total_rows) ; "
                       f"WARN si le minimum est inférieur à {MIN_DAY_VOLUME_RATIO:.0%} du maximum",
                       smallest, largest, _warn_if(smallest < MIN_DAY_VOLUME_RATIO * largest)))
    ratio_failed = reject_ratio(stats) > config.max_reject_ratio
    rows.append(_check("reject_ratio", "CHECK",
                       f"Part de lignes rejetées ; FAIL au-delà de {config.max_reject_ratio}",
                       stats.rejected_rows, stats.input_rows, "FAIL" if ratio_failed else "OK"))
    rows.append(_fingerprint_check(stats.fingerprints))
    return rows


def quality_checks_frame(spark: SparkSession, rows: List[tuple]) -> DataFrame:
    return spark.createDataFrame(rows, QUALITY_CHECKS_SCHEMA)
