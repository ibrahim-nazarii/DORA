-- =============================================================================
-- 04_processed_tables.hql - Tables externes Parquet sur les sorties Spark
-- -----------------------------------------------------------------------------
-- Variables : db, base
--
-- - Parquet (snappy) écrit par Spark : format colonne, lu nativement par Hive 4
--   (ORC écrit par Spark échoue dans le Hive Docker, cf. TP06).
-- - En Parquet, Hive associe les colonnes par NOM : noms et types doivent être
--   exactement ceux des fichiers Spark (contrat §3.1 à §3.5). Correspondance :
--   string->STRING, int->INT, bigint->BIGINT, double->DOUBLE,
--   boolean->BOOLEAN, timestamp->TIMESTAMP (INT96), array<string>->ARRAY<STRING>.
--   Un INT déclaré BIGINT (ou l'inverse) ferait échouer la lecture.
-- - La colonne de partition event_date n'est PAS dans la liste des colonnes :
--   Spark ne l'écrit pas dans les fichiers, elle vient du nom du dossier
--   event_date=YYYY-MM-DD. Elle est déclarée dans PARTITIONED BY.
-- - Un seul niveau de partition (la date) : 90 dossiers d'un fichier chacun.
--   Partitionner aussi par application donnerait 1 080 petits fichiers.
-- - DROP + CREATE : rejouable, sans perte de données (tables externes).
-- =============================================================================

USE ${hivevar:db};

-- -----------------------------------------------------------------------------
-- processed_events : événements valides, typés et enrichis (contrat §3.1).
-- 56 colonnes + partition event_date.
-- -----------------------------------------------------------------------------
DROP TABLE IF EXISTS processed_events;
CREATE EXTERNAL TABLE processed_events (
  event_id             STRING,
  event_ts             TIMESTAMP,
  event_hour           INT,
  app_id               STRING,
  team_id              STRING,
  owner_team_id        STRING,
  service_name         STRING,
  environment          STRING,
  region               STRING,
  endpoint             STRING,
  event_type           STRING,
  severity             STRING,
  status_code          INT,
  status_class         STRING,
  response_time_ms     INT,
  bytes_in             BIGINT,
  bytes_out            BIGINT,
  request_id           STRING,
  trace_id             STRING,
  session_id           STRING,
  user_type            STRING,
  channel              STRING,
  `dependency`         STRING,
  deployment_id        STRING,
  build_version        STRING,
  host                 STRING,
  pod_name             STRING,
  retry_count          INT,
  error_code           STRING,
  is_sla_breach        BOOLEAN,
  message              STRING,
  app_name             STRING,
  criticality          STRING,
  runtime              STRING,
  tier                 STRING,
  primary_region       STRING,
  is_primary_region    BOOLEAN,
  team_name            STRING,
  team_domain          STRING,
  team_location        STRING,
  service_audience     STRING,
  sla_ms               INT,
  availability_target  DOUBLE,
  rto_minutes          INT,
  rpo_minutes          INT,
  deployment_strategy  STRING,
  deployed_at          TIMESTAMP,
  is_error_4xx         BOOLEAN,
  is_error_5xx         BOOLEAN,
  is_sla_breach_calc   BOOLEAN,
  sla_overshoot_ms     INT,
  latency_bucket       STRING,
  dq_flags             ARRAY<STRING>,
  dq_flag_count        INT,
  run_id               STRING,
  processed_at         TIMESTAMP
)
COMMENT 'Evenements valides enrichis par Spark (Parquet), 1 fichier par jour'
PARTITIONED BY (event_date STRING)
STORED AS PARQUET
LOCATION '${hivevar:base}/processed/events'
TBLPROPERTIES ('external.table.purge'='false');

-- -----------------------------------------------------------------------------
-- processed_app_daily_metrics : indicateurs par jour x application x
-- environnement (contrat §3.2). Taux en fraction 0..1, availability_pct en %.
-- 28 colonnes + partition event_date.
-- -----------------------------------------------------------------------------
DROP TABLE IF EXISTS processed_app_daily_metrics;
CREATE EXTERNAL TABLE processed_app_daily_metrics (
  app_id                   STRING,
  app_name                 STRING,
  owner_team_id            STRING,
  criticality              STRING,
  tier                     STRING,
  environment              STRING,
  event_count              BIGINT,
  success_count            BIGINT,
  error_4xx_count          BIGINT,
  error_5xx_count          BIGINT,
  error_4xx_rate           DOUBLE,
  error_5xx_rate           DOUBLE,
  availability_pct         DOUBLE,
  availability_target      DOUBLE,
  availability_target_met  BOOLEAN,
  sla_ms                   INT,
  sla_breach_count         BIGINT,
  sla_breach_rate          DOUBLE,
  avg_response_time_ms     DOUBLE,
  p50_response_time_ms     INT,
  p95_response_time_ms     INT,
  p99_response_time_ms     INT,
  max_response_time_ms     INT,
  avg_retry_count          DOUBLE,
  total_bytes_in           BIGINT,
  total_bytes_out          BIGINT,
  dq_flagged_count         BIGINT,
  run_id                   STRING
)
COMMENT 'Indicateurs journaliers par application et environnement (Parquet)'
PARTITIONED BY (event_date STRING)
STORED AS PARQUET
LOCATION '${hivevar:base}/processed/app_daily_metrics'
TBLPROPERTIES ('external.table.purge'='false');

-- -----------------------------------------------------------------------------
-- processed_team_daily_metrics : indicateurs par jour x équipe x environnement,
-- avec le budget de l'équipe (contrat §3.3). budget_year_mismatch = true pour
-- décembre 2025 (seul le budget 2026 est fourni).
-- 25 colonnes + partition event_date.
-- -----------------------------------------------------------------------------
DROP TABLE IF EXISTS processed_team_daily_metrics;
CREATE EXTERNAL TABLE processed_team_daily_metrics (
  team_id                   STRING,
  team_name                 STRING,
  team_domain               STRING,
  environment               STRING,
  app_count                 BIGINT,
  event_count               BIGINT,
  error_5xx_count           BIGINT,
  error_5xx_rate            DOUBLE,
  sla_breach_count          BIGINT,
  sla_breach_rate           DOUBLE,
  avg_response_time_ms      DOUBLE,
  p95_response_time_ms      INT,
  critical_app_event_count  BIGINT,
  incident_window_count     BIGINT,
  budget_year               INT,
  currency                  STRING,
  annual_budget             BIGINT,
  run_budget                BIGINT,
  cloud_budget              BIGINT,
  compliance_budget         BIGINT,
  run_budget_ratio          DOUBLE,
  daily_run_budget          DOUBLE,
  run_cost_per_1k_events    DOUBLE,
  budget_year_mismatch      BOOLEAN,
  run_id                    STRING
)
COMMENT 'Indicateurs journaliers par equipe et environnement, avec budget (Parquet)'
PARTITIONED BY (event_date STRING)
STORED AS PARQUET
LOCATION '${hivevar:base}/processed/team_daily_metrics'
TBLPROPERTIES ('external.table.purge'='false');

-- -----------------------------------------------------------------------------
-- processed_incidents : incidents détectés en prod (contrat §3.5), recalculés
-- sur toutes les dates à chaque run. Non partitionnée : ~190 lignes, 1 fichier.
-- 22 colonnes.
-- -----------------------------------------------------------------------------
DROP TABLE IF EXISTS processed_incidents;
CREATE EXTERNAL TABLE processed_incidents (
  incident_id          STRING,
  app_id               STRING,
  app_name             STRING,
  owner_team_id        STRING,
  criticality          STRING,
  start_ts             TIMESTAMP,
  end_ts               TIMESTAMP,
  duration_minutes     INT,
  window_count         INT,
  event_count          BIGINT,
  error_5xx_count      BIGINT,
  max_error_5xx_rate   DOUBLE,
  sla_breach_count     BIGINT,
  max_sla_breach_rate  DOUBLE,
  trigger_type         STRING,
  severity             STRING,
  rto_minutes          INT,
  rto_breached         BOOLEAN,
  `status`             STRING,
  incident_date        STRING,
  evidence_path        STRING,
  detected_run_id      STRING
)
COMMENT 'Incidents detectes (fenetres horaires prod fusionnees), lien vers la partition de preuve'
STORED AS PARQUET
LOCATION '${hivevar:base}/processed/incidents'
TBLPROPERTIES ('external.table.purge'='false');

-- -----------------------------------------------------------------------------
-- processed_deployment_metrics : indicateurs par déploiement (contrat §3.4).
-- Non partitionnée : 48 lignes, 1 fichier. 13 colonnes.
-- -----------------------------------------------------------------------------
DROP TABLE IF EXISTS processed_deployment_metrics;
CREATE EXTERNAL TABLE processed_deployment_metrics (
  deployment_id             STRING,
  app_id                    STRING,
  build_version             STRING,
  deployment_strategy       STRING,
  deployed_at               TIMESTAMP,
  event_count               BIGINT,
  events_before_deployment  BIGINT,
  first_event_ts            TIMESTAMP,
  last_event_ts             TIMESTAMP,
  error_5xx_rate            DOUBLE,
  sla_breach_rate           DOUBLE,
  p95_response_time_ms      INT,
  run_id                    STRING
)
COMMENT 'Indicateurs par deploiement (version) sur toute la periode'
STORED AS PARQUET
LOCATION '${hivevar:base}/processed/deployment_metrics'
TBLPROPERTIES ('external.table.purge'='false');

-- Découverte des partitions event_date=... (tables partitionnées uniquement).
-- Attendu après un run complet : 90 partitions pour chacune.
MSCK REPAIR TABLE processed_events;
MSCK REPAIR TABLE processed_app_daily_metrics;
MSCK REPAIR TABLE processed_team_daily_metrics;
