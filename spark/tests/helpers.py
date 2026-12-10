"""Construction de mini Data Lakes synthétiques (référentiels réels copiés depuis tests/data)."""
import csv
import itertools
import shutil
import uuid
from pathlib import Path

from dora_pipeline.config import PipelineConfig
from dora_pipeline.schemas import EXPECTED_HEADER, RAW_COLUMNS

REFERENCE_DIR = Path(__file__).resolve().parent / "data" / "reference"
_sequence = itertools.count()


def _load(name):
    with (REFERENCE_DIR / name / f"{name}.csv").open(newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


APPS = {row["app_id"]: row for row in _load("applications")}
SERVICES = {row["app_id"]: row for row in _load("services")}
SLA_MS = {row["app_id"]: int(row["sla_ms"]) for row in _load("sla_contracts")}
DEPLOYMENTS = {}
for _row in _load("deployments"):
    DEPLOYMENTS.setdefault(_row["app_id"], []).append(_row)


def make_event(app="payment-api", ts="2026-01-15T10:00:00", status=200, rt=None, env="prod",
               deployment_index=0, **overrides):
    """Événement de l'application `app` cohérent avec les référentiels ; overrides remplace des valeurs brutes."""
    app_id = app
    seq = next(_sequence)
    service = SERVICES[app_id]
    deployment = DEPLOYMENTS[app_id][deployment_index]
    sla = SLA_MS[app_id]
    rt = sla // 2 if rt is None else rt
    severity = "ERROR" if status >= 500 else "WARN" if status >= 400 else "INFO"
    error_code = "HTTP_500" if status >= 500 else "VALIDATION_ERROR" if status >= 400 else ""
    day = ts[:10]
    row = {
        "event_id": str(uuid.uuid5(uuid.NAMESPACE_URL, f"dora-test-{seq}")),
        "event_ts": ts,
        "event_date": day,
        "event_hour": ts[11:13],
        "app_id": app_id,
        "team_id": APPS[app_id]["team_id"],
        "service_name": service["service_name"],
        "environment": env,
        "region": APPS[app_id]["primary_region"],
        "endpoint": service["endpoint"],
        "event_type": "http_request",
        "severity": severity,
        "status_code": str(status),
        "response_time_ms": str(rt),
        "bytes_in": "1000",
        "bytes_out": "2000",
        "request_id": f"req-{day.replace('-', '')}-{seq:08d}",
        "trace_id": f"trace-{seq:06d}",
        "session_id": f"sess-{seq:06d}",
        "user_type": "customer",
        "channel": "web",
        "dependency": "none",
        "deployment_id": deployment["deployment_id"],
        "build_version": deployment["build_version"],
        "host": "host-001",
        "pod_name": f"pod-{app_id}-01",
        "retry_count": "0",
        "error_code": error_code,
        "is_sla_breach": "true" if rt > sla else "false",
        "message": f"{severity} on {app_id} {service['endpoint']}",
    }
    row.update(overrides)
    return row


def csv_line(row):
    return ",".join(row[name] for name in RAW_COLUMNS)


def window_events(app_id, day, hour, count, errors=0, breaches=0, env="prod"):
    """`count` événements dans une heure : les `errors` premiers en 503, les `breaches` derniers lents."""
    sla = SLA_MS[app_id]
    events = []
    for index in range(count):
        status = 503 if index < errors else 200
        rt = sla * 3 if index >= count - breaches else sla // 2
        ts = f"{day}T{hour:02d}:{index % 60:02d}:00"
        events.append(make_event(app_id, ts, status=status, rt=rt, env=env))
    return events


def write_datalake(base, days, headers=None):
    """Écrit reference/ et raw/ ; days = {date ISO: [dict ou ligne CSV brute]}. Retourne l'URI file://."""
    base = Path(base)
    shutil.copytree(REFERENCE_DIR, base / "reference")
    headers = headers or {}
    for day, rows in days.items():
        year, month, dom = day.split("-")
        folder = base / "raw" / "application_logs" / f"year={year}" / f"month={month}" / f"day={dom}"
        folder.mkdir(parents=True)
        lines = [headers.get(day, EXPECTED_HEADER)]
        lines += [row if isinstance(row, str) else csv_line(row) for row in rows]
        (folder / "application_logs.csv").write_text("\n".join(lines) + "\n", encoding="utf-8")
    return f"file://{base}"


def make_config(base_uri, run_id="run_test", **kwargs):
    return PipelineConfig(base_path=base_uri, run_id=run_id, shuffle_partitions=2, **kwargs)
