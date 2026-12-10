"""Configuration du pipeline : chemins dérivés du base_path, seuils et réglages Spark."""
import json
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from typing import Dict, Optional

APP_NAME = "dora-tp08-pipeline"

REFERENCE_TABLES = ("applications", "teams", "team_budgets", "services", "sla_contracts", "deployments")

STATUS_SUCCESS = "SUCCESS"
STATUS_FAILED = "FAILED"
STATUS_FAILED_QUALITY = "FAILED_QUALITY"


def spark_conf(shuffle_partitions: int) -> Dict[str, str]:
    """Réglages appliqués à la SparkSession (job et tests)."""
    return {
        "spark.sql.sources.partitionOverwriteMode": "dynamic",
        "spark.sql.sources.partitionColumnTypeInference.enabled": "false",
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.shuffle.partitions": str(shuffle_partitions),
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.ansi.enabled": "false",
        "spark.sql.parquet.compression.codec": "snappy",
        # Une date mal formée doit donner NULL (rejet invalid_*), pas une SparkUpgradeException.
        "spark.sql.legacy.timeParserPolicy": "CORRECTED",
    }


def new_run_id(now: Optional[datetime] = None) -> str:
    """Identifiant de run au format run_YYYYMMDDTHHMMSSZ (UTC)."""
    now = now or datetime.now(timezone.utc)
    return now.astimezone(timezone.utc).strftime("run_%Y%m%dT%H%M%SZ")


@dataclass(frozen=True)
class PipelineConfig:
    """Paramètres d'une exécution ; tous les chemins sont dérivés de base_path."""

    base_path: str
    run_id: str
    start_date: Optional[str] = None
    end_date: Optional[str] = None
    shuffle_partitions: int = 8
    incident_min_events: int = 10
    incident_error_rate: float = 0.25
    incident_breach_rate: float = 0.60
    recent_days: int = 7
    max_reject_ratio: float = 0.05

    def __post_init__(self):
        object.__setattr__(self, "base_path", self.base_path.rstrip("/"))

    @property
    def raw_logs_path(self) -> str:
        return f"{self.base_path}/raw/application_logs"

    def reference_path(self, name: str) -> str:
        return f"{self.base_path}/reference/{name}"

    def processed_path(self, name: str) -> str:
        return f"{self.base_path}/processed/{name}"

    def hbase_export_path(self, name: str) -> str:
        return f"{self.base_path}/processed/hbase_export/{name}"

    def audit_run_path(self, name: str) -> str:
        """Dossier de partition run_id=<run_id> d'un jeu d'audit."""
        return f"{self.base_path}/audit/{name}/run_id={self.run_id}"

    def to_json(self) -> str:
        return json.dumps(asdict(self), sort_keys=True)
