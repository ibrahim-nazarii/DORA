-- =============================================================================
-- 02_raw_tables.hql - Table externe sur la zone raw (logs CSV bruts)
-- -----------------------------------------------------------------------------
-- Variables : db, base
--
-- - EXTERNAL : Hive ne possède pas les fichiers. DROP TABLE supprime la
--   définition, jamais les données (external.table.purge=false, explicite).
--   DROP + CREATE rend le script rejouable et garantit qu'aucune ancienne
--   définition (ex. TP06) ne survit avec un mauvais schéma.
-- - Les 30 colonnes sont dans l'ordre exact de l'en-tête CSV : en TEXTFILE,
--   Hive associe les champs par POSITION, pas par nom.
-- - Partitions year/month/day = dossiers year=YYYY/month=MM/day=DD fournis.
--   Valeurs de type STRING ('01' et non 1) : elles reprennent le texte des
--   dossiers, zéros compris.
-- - Typage "confort" (INT, BOOLEAN) : une valeur invalide devient NULL sans
--   erreur. Le contrôle qualité de référence est fait par Spark, pas ici.
-- - year, month, day et dependency sont des mots-clés NON réservés de Hive 4
--   (utilisables tels quels dans les requêtes) ; backticks par prudence ici.
-- =============================================================================

USE ${hivevar:db};

DROP TABLE IF EXISTS raw_application_logs;

CREATE EXTERNAL TABLE raw_application_logs (
  event_id          STRING,
  event_ts          STRING,
  event_date        STRING,
  event_hour        INT,
  app_id            STRING,
  team_id           STRING,
  service_name      STRING,
  environment       STRING,
  region            STRING,
  endpoint          STRING,
  event_type        STRING,
  severity          STRING,
  status_code       INT,
  response_time_ms  INT,
  bytes_in          BIGINT,
  bytes_out         BIGINT,
  request_id        STRING,
  trace_id          STRING,
  session_id        STRING,
  user_type         STRING,
  channel           STRING,
  `dependency`      STRING,
  deployment_id     STRING,
  build_version     STRING,
  host              STRING,
  pod_name          STRING,
  retry_count       INT,
  error_code        STRING,
  is_sla_breach     BOOLEAN,
  message           STRING
)
COMMENT 'Logs applicatifs bruts (CSV fournis, lecture seule), 1 fichier par jour'
PARTITIONED BY (`year` STRING, `month` STRING, `day` STRING)
ROW FORMAT DELIMITED
  FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '${hivevar:base}/raw/application_logs'
TBLPROPERTIES (
  'skip.header.line.count'='1',
  'external.table.purge'='false'
);

-- Découverte des 90 dossiers year=/month=/day= existants (attendu : 90 partitions).
MSCK REPAIR TABLE raw_application_logs;
