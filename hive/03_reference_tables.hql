-- =============================================================================
-- 03_reference_tables.hql - Tables externes sur les 6 référentiels CSV
-- -----------------------------------------------------------------------------
-- Variables : db, base
--
-- Un dossier par référentiel (reference/<nom>/<nom>.csv) : chaque table pointe
-- sur son dossier. Petites tables non partitionnées (6 à 48 lignes) : pas de
-- MSCK. En-tête CSV ignoré (skip.header.line.count). Colonnes dans l'ordre du
-- fichier (association par position en TEXTFILE), typées comme dans Spark.
-- deployed_at reste STRING (texte ISO "2026-01-05T09:00:00" tel que fourni) :
-- le référentiel est exposé brut ; la version typée TIMESTAMP est produite par
-- Spark (processed_events.deployed_at, processed_deployment_metrics.deployed_at).
-- location est un mot-clé non réservé de Hive : backticks par prudence.
-- =============================================================================

USE ${hivevar:db};

-- Applications (12 lignes) : équipe propriétaire, criticité, tier, région principale.
DROP TABLE IF EXISTS ref_applications;
CREATE EXTERNAL TABLE ref_applications (
  app_id          STRING,
  app_name        STRING,
  team_id         STRING,
  criticality     STRING,
  runtime         STRING,
  tier            STRING,
  primary_region  STRING
)
COMMENT 'Referentiel des applications'
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '${hivevar:base}/reference/applications'
TBLPROPERTIES ('skip.header.line.count'='1', 'external.table.purge'='false');

-- Équipes (6 lignes).
DROP TABLE IF EXISTS ref_teams;
CREATE EXTERNAL TABLE ref_teams (
  team_id     STRING,
  team_name   STRING,
  domain      STRING,
  `location`  STRING
)
COMMENT 'Referentiel des equipes responsables'
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '${hivevar:base}/reference/teams'
TBLPROPERTIES ('skip.header.line.count'='1', 'external.table.purge'='false');

-- Budgets par équipe (6 lignes, budget_year = 2026 uniquement).
DROP TABLE IF EXISTS ref_team_budgets;
CREATE EXTERNAL TABLE ref_team_budgets (
  team_id            STRING,
  budget_year        INT,
  currency           STRING,
  annual_budget      BIGINT,
  cloud_budget       BIGINT,
  run_budget         BIGINT,
  compliance_budget  BIGINT,
  run_budget_ratio   DOUBLE,
  budget_domain      STRING
)
COMMENT 'Referentiel budgetaire par equipe'
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '${hivevar:base}/reference/team_budgets'
TBLPROPERTIES ('skip.header.line.count'='1', 'external.table.purge'='false');

-- Services et endpoints (12 lignes, 1 service par application).
DROP TABLE IF EXISTS ref_services;
CREATE EXTERNAL TABLE ref_services (
  service_name  STRING,
  app_id        STRING,
  endpoint      STRING,
  audience      STRING,
  criticality   STRING
)
COMMENT 'Referentiel des services et endpoints'
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '${hivevar:base}/reference/services'
TBLPROPERTIES ('skip.header.line.count'='1', 'external.table.purge'='false');

-- Contrats SLA (12 lignes) : seuil de latence, cible de disponibilité, RTO, RPO.
DROP TABLE IF EXISTS ref_sla_contracts;
CREATE EXTERNAL TABLE ref_sla_contracts (
  app_id               STRING,
  sla_ms               INT,
  availability_target  DOUBLE,
  rto_minutes          INT,
  rpo_minutes          INT
)
COMMENT 'Objectifs SLA, disponibilite, RTO et RPO par application'
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '${hivevar:base}/reference/sla_contracts'
TBLPROPERTIES ('skip.header.line.count'='1', 'external.table.purge'='false');

-- Déploiements (48 lignes, 4 versions par application).
DROP TABLE IF EXISTS ref_deployments;
CREATE EXTERNAL TABLE ref_deployments (
  deployment_id  STRING,
  app_id         STRING,
  build_version  STRING,
  deployed_at    STRING,
  strategy       STRING
)
COMMENT 'Versions et strategies de deploiement (deployed_at au format ISO texte)'
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '${hivevar:base}/reference/deployments'
TBLPROPERTIES ('skip.header.line.count'='1', 'external.table.purge'='false');
