-- =============================================================================
-- 05_audit_tables.hql - Tables externes sur la zone audit
-- -----------------------------------------------------------------------------
-- Variables : db, base
--
-- Trois tables Parquet écrites par Spark, partitionnées par run_id : chaque
-- exécution ajoute un dossier run_id=run_YYYYMMDDTHHMMSSZ, rien n'est écrasé.
-- Deux tables CSV écrites par les scripts shell (sans en-tête) :
--   - manifeste d'ingestion (load_id=...) : quels fichiers, quelles empreintes ;
--   - contrôle partitions Hive / dossiers HDFS (check_date=...).
-- La colonne de partition (run_id, load_id, check_date) n'est pas dans la
-- liste des colonnes : sa valeur vient du nom du dossier.
-- Si un dossier n'existe pas encore (ex. aucun rejet), Hive le crée vide.
-- =============================================================================

USE ${hivevar:db};

-- -----------------------------------------------------------------------------
-- audit_rejects : lignes rejetées, valeurs brutes d'origine (toutes en STRING)
-- + raisons du rejet (contrat §3 "Rejects dataset"). 36 colonnes + run_id.
-- _corrupt_record commence par "_" : un identifiant Hive doit commencer par une
-- lettre ou un chiffre, les backticks sont donc obligatoires.
-- -----------------------------------------------------------------------------
DROP TABLE IF EXISTS audit_rejects;
CREATE EXTERNAL TABLE audit_rejects (
  event_id           STRING,
  event_ts           STRING,
  event_date         STRING,
  event_hour         STRING,
  app_id             STRING,
  team_id            STRING,
  service_name       STRING,
  environment        STRING,
  region             STRING,
  endpoint           STRING,
  event_type         STRING,
  severity           STRING,
  status_code        STRING,
  response_time_ms   STRING,
  bytes_in           STRING,
  bytes_out          STRING,
  request_id         STRING,
  trace_id           STRING,
  session_id         STRING,
  user_type          STRING,
  channel            STRING,
  `dependency`       STRING,
  deployment_id      STRING,
  build_version      STRING,
  host               STRING,
  pod_name           STRING,
  retry_count        STRING,
  error_code         STRING,
  is_sla_breach      STRING,
  message            STRING,
  source_file        STRING,
  partition_date     STRING,
  `_corrupt_record`  STRING,
  rejection_reasons  ARRAY<STRING>,
  rejection_count    INT,
  rejected_at        TIMESTAMP
)
COMMENT 'Lignes rejetees par Spark (valeurs brutes) et raisons du rejet'
PARTITIONED BY (run_id STRING)
STORED AS PARQUET
LOCATION '${hivevar:base}/audit/rejects'
TBLPROPERTIES ('external.table.purge'='false');

-- -----------------------------------------------------------------------------
-- audit_quality_checks : une ligne par règle REJECT / FLAG / CHECK et par run.
-- 7 colonnes + run_id.
-- -----------------------------------------------------------------------------
DROP TABLE IF EXISTS audit_quality_checks;
CREATE EXTERNAL TABLE audit_quality_checks (
  rule_id        STRING,
  rule_type      STRING,
  description    STRING,
  affected_rows  BIGINT,
  total_rows     BIGINT,
  ratio          DOUBLE,
  `status`       STRING
)
COMMENT 'Resultat de chaque regle qualite par execution Spark'
PARTITIONED BY (run_id STRING)
STORED AS PARQUET
LOCATION '${hivevar:base}/audit/quality_checks'
TBLPROPERTIES ('external.table.purge'='false');

-- -----------------------------------------------------------------------------
-- audit_runs : résumé d'exécution, une ligne par run (identifiant YARN,
-- paramètres, durées, volumes, compteurs par règle, chemins produits).
-- 24 colonnes + run_id.
-- -----------------------------------------------------------------------------
DROP TABLE IF EXISTS audit_runs;
CREATE EXTERNAL TABLE audit_runs (
  `status`               STRING,
  error_message          STRING,
  yarn_application_id    STRING,
  spark_version          STRING,
  master                 STRING,
  deploy_mode            STRING,
  spark_user             STRING,
  base_path              STRING,
  start_date             STRING,
  end_date               STRING,
  parameters             STRING,
  started_at             TIMESTAMP,
  ended_at               TIMESTAMP,
  duration_seconds       DOUBLE,
  input_partition_count  INT,
  input_files            ARRAY<STRING>,
  input_rows             BIGINT,
  valid_rows             BIGINT,
  rejected_rows          BIGINT,
  flagged_rows           BIGINT,
  reject_counts          MAP<STRING,BIGINT>,
  flag_counts            MAP<STRING,BIGINT>,
  incident_count         BIGINT,
  output_paths           MAP<STRING,STRING>
)
COMMENT 'Resume de chaque execution Spark (1 ligne par run)'
PARTITIONED BY (run_id STRING)
STORED AS PARQUET
LOCATION '${hivevar:base}/audit/runs'
TBLPROPERTIES ('external.table.purge'='false');

-- -----------------------------------------------------------------------------
-- audit_ingestion_manifest : un fichier manifest.csv (sans en-tête) par
-- chargement HDFS (scripts/01_load_hdfs.sh). loaded_at reste STRING (ISO UTC
-- produit par le script). 7 colonnes + load_id.
-- -----------------------------------------------------------------------------
DROP TABLE IF EXISTS audit_ingestion_manifest;
CREATE EXTERNAL TABLE audit_ingestion_manifest (
  hdfs_path      STRING,
  size_bytes     BIGINT,
  line_count     BIGINT,
  sha256         STRING,
  hdfs_checksum  STRING,
  loaded_at      STRING,
  loaded_by      STRING
)
COMMENT 'Manifeste des fichiers charges dans HDFS (taille, lignes, empreintes)'
PARTITIONED BY (load_id STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '${hivevar:base}/audit/ingestion_manifest'
TBLPROPERTIES ('external.table.purge'='false');

-- -----------------------------------------------------------------------------
-- audit_hive_partition_checks : comparaison nombre de partitions Hive /
-- nombre de dossiers HDFS (scripts/03_create_hive.sh), checks.csv sans en-tête.
-- 6 colonnes + check_date.
-- -----------------------------------------------------------------------------
DROP TABLE IF EXISTS audit_hive_partition_checks;
CREATE EXTERNAL TABLE audit_hive_partition_checks (
  check_ts              STRING,
  table_name            STRING,
  hive_partition_count  INT,
  hdfs_dir_count        INT,
  `status`              STRING,
  `comment`             STRING
)
COMMENT 'Controle partitions Hive contre dossiers HDFS'
PARTITIONED BY (check_date STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '${hivevar:base}/audit/hive_partition_checks'
TBLPROPERTIES ('external.table.purge'='false');

-- Découverte des partitions existantes (toutes les tables d'audit sont partitionnées).
MSCK REPAIR TABLE audit_rejects;
MSCK REPAIR TABLE audit_quality_checks;
MSCK REPAIR TABLE audit_runs;
MSCK REPAIR TABLE audit_ingestion_manifest;
MSCK REPAIR TABLE audit_hive_partition_checks;
