"""Fenêtres horaires, seuils (bornes incluses), fusion gaps-and-islands, sévérité et RTO."""
from datetime import datetime

import pytest
from helpers import make_config, write_datalake

from dora_pipeline import incidents, io, transforms

COLUMNS = "app_id string, owner_team_id string, environment string, event_date string, event_hour int, " \
          "is_error_5xx boolean, is_sla_breach_calc boolean"
TEAMS = {"payment-api": "team_payments", "billing-worker": "team_payments", "ticketing-api": "team_support",
         "fraud-detector": "team_risk", "crm-sync": "team_support", "notification-api": "team_mobile",
         "metrics-api": "team_data"}


def _window(app_id, day, hour, count, errors=0, breaches=0, env="prod"):
    return [(app_id, TEAMS[app_id], env, day, hour, index < errors, index >= count - breaches)
            for index in range(count)]


@pytest.fixture(scope="module")
def result(spark, tmp_path_factory):
    rows = []
    rows += _window("payment-api", "2026-01-14", 23, 12, errors=3)   # 25 % pile : signalée
    rows += _window("payment-api", "2026-01-15", 0, 10, errors=5)    # minuit franchi : même incident
    rows += _window("payment-api", "2026-01-15", 1, 10)              # heure normale : coupure
    rows += _window("payment-api", "2026-01-15", 2, 10, errors=4)    # nouvel incident
    rows += _window("billing-worker", "2026-01-15", 5, 10, errors=2, breaches=6)  # 60 % SLA pile
    rows += _window("billing-worker", "2026-01-15", 6, 10, errors=3, breaches=7)  # les deux seuils
    rows += _window("ticketing-api", "2026-01-15", 8, 10, errors=10)
    rows += _window("fraud-detector", "2026-01-15", 9, 10, errors=3)
    rows += _window("crm-sync", "2026-01-15", 9, 9, errors=9)                     # trop peu d'événements
    rows += _window("notification-api", "2026-01-15", 9, 20, errors=20, env="preprod")  # hors prod
    rows += _window("metrics-api", "2026-01-15", 9, 10, errors=2, breaches=5)     # sous les seuils
    events = spark.createDataFrame(rows, COLUMNS)
    base = write_datalake(tmp_path_factory.mktemp("incidents"), {})
    config = make_config(base, run_id="run_incidents")
    apps = transforms.prepare_lookups(io.read_references(spark, config)).apps
    found, flagged = incidents.build_incidents(events, apps, config)
    return config, {row.incident_id: row for row in found.collect()}, flagged.collect()


def test_flagged_windows_and_triggers(result):
    _, _, flagged = result
    triggers = {(w.app_id, w.event_date, w.event_hour): w.trigger for w in flagged}
    assert triggers == {
        ("payment-api", "2026-01-14", 23): "ERROR_RATE",
        ("payment-api", "2026-01-15", 0): "ERROR_RATE",
        ("payment-api", "2026-01-15", 2): "ERROR_RATE",
        ("billing-worker", "2026-01-15", 5): "SLA_BREACH",
        ("billing-worker", "2026-01-15", 6): "ERROR_RATE+SLA_BREACH",
        ("ticketing-api", "2026-01-15", 8): "ERROR_RATE",
        ("fraud-detector", "2026-01-15", 9): "ERROR_RATE",
    }


def test_merge_across_midnight(result):
    config, found, _ = result
    incident = found["payment-api#2026011423"]
    assert (incident.start_ts, incident.end_ts) == (datetime(2026, 1, 14, 23), datetime(2026, 1, 15, 1))
    assert (incident.window_count, incident.duration_minutes) == (2, 120)
    assert (incident.event_count, incident.error_5xx_count) == (22, 8)
    assert incident.max_error_5xx_rate == 0.5
    assert (incident.severity, incident.rto_breached, incident.trigger_type) == ("P1", True, "ERROR_RATE")
    assert incident.incident_date == "2026-01-14"
    assert incident.evidence_path == f"{config.base_path}/processed/events/event_date=2026-01-14"
    assert (incident.status, incident.detected_run_id) == ("DETECTED", "run_incidents")
    assert (incident.app_name, incident.owner_team_id, incident.rto_minutes) == ("Payment API", "team_payments", 60)


def test_non_consecutive_hours_are_split(result):
    _, found, _ = result
    assert sorted(found) == [
        "billing-worker#2026011505", "fraud-detector#2026011509", "payment-api#2026011423",
        "payment-api#2026011502", "ticketing-api#2026011508",
    ]
    single = found["payment-api#2026011502"]
    assert (single.window_count, single.duration_minutes, single.rto_breached) == (1, 60, False)


@pytest.mark.parametrize("incident_id, severity, rto_breached, trigger_type", [
    ("payment-api#2026011502", "P1", False, "ERROR_RATE"),        # critique
    ("billing-worker#2026011505", "P1", True, "MIXED"),           # high mais 120 min > RTO 60
    ("fraud-detector#2026011509", "P2", False, "ERROR_RATE"),     # high
    ("ticketing-api#2026011508", "P3", False, "ERROR_RATE"),      # medium
])
def test_severity_and_rto(result, incident_id, severity, rto_breached, trigger_type):
    _, found, _ = result
    incident = found[incident_id]
    assert (incident.severity, incident.rto_breached, incident.trigger_type) == (severity, rto_breached, trigger_type)
