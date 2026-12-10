-- =============================================================================
-- 10_analyses.hql - Requêtes d'analyse demandées par l'énoncé
-- -----------------------------------------------------------------------------
-- Variables : db
--
--   Q0  référentiels                      (interroger les référentiels)
--   Q1  volume d'événements par jour      (raw + processed, réconciliation)
--   Q2  applications les plus en erreur  (prod)
--   Q3  dépassements de SLA et incidents
--   Q4  indicateurs par équipe, avec budget
--   Q5  audit : runs, contrôles qualité, rejets, traçabilité
--
-- Règles suivies :
--   - les tables d'indicateurs (quelques Ko par jour) servent aux analyses sur
--     toute la période ; processed_events (niveau événement) n'est lue qu'avec
--     un filtre sur event_date (élagage de partitions) ;
--   - la zone raw n'est lue qu'avec un filtre sur year/month/day.
--   - "dernière semaine" = 2026-02-22 .. 2026-02-28 (fin du jeu fourni).
-- Valeurs "attendu" : mesurées sur les données fournies (avec les seuils
-- d'incident par défaut : 10 événements, 25 % de 5xx ou 60 % hors SLA).
-- =============================================================================

USE ${hivevar:db};

-- Les tables externes sont alimentées hors de Hive (Spark, hdfs dfs -put) :
-- les statistiques du métastore ne sont pas fiables. On force la lecture
-- réelle des fichiers au lieu d'une réponse tirée des statistiques.
SET hive.compute.query.using.stats=false;

-- Jointures exécutées comme des jointures MapReduce classiques (shuffle). Par
-- défaut, Hive les convertit en map join, ce qui lance une tâche locale
-- (MapredLocalTask) dans une JVM séparée pour construire la table de hachage :
-- avec Hive 4 sur MapReduce, cette JVM échoue dans l'image Docker du cours
-- ("return code 1 from MapredLocalTask"). Les référentiels étant minuscules,
-- la jointure classique ne coûte presque rien de plus.
SET hive.auto.convert.join=false;


-- =============================================================================
-- Q0 - Référentiels : une ligne par application avec son équipe, son contrat
-- SLA et le budget de l'équipe. Montre que les 6 CSV sont lisibles et
-- joignables (en-têtes ignorés, types corrects : sla_ms et budgets non NULL).
-- Attendu : 12 lignes, aucune valeur NULL.
-- =============================================================================
SELECT a.app_id,
       a.criticality,
       a.tier,
       t.team_name,
       s.sla_ms,
       s.availability_target,
       s.rto_minutes,
       b.budget_year,
       b.run_budget,
       b.currency
FROM ref_applications a
JOIN ref_teams t          ON t.team_id = a.team_id
JOIN ref_sla_contracts s  ON s.app_id = a.app_id
LEFT JOIN ref_team_budgets b ON b.team_id = a.team_id
ORDER BY sla_ms, app_id;


-- =============================================================================
-- Q1a - Volume par jour, zone raw, réconcilié avec la zone processed
-- (janvier 2026 : 31 partitions sur 90 lues grâce au filtre year/month).
-- Montre : (1) le volume brut par jour, calculé sur les colonnes de partition ;
-- (2) qu'aucun événement n'est perdu entre raw et processed
-- (rejected_or_missing = lignes brutes absentes des indicateurs : rejets).
-- Attendu : 10 000 par jour, rejected_or_missing = 0 (0 rejet sur ces données).
-- Coût : lecture de 31 CSV (~100 Mo) -> environ une minute dans Docker.
-- =============================================================================
WITH raw_by_day AS (
  SELECT concat(year, '-', month, '-', day) AS log_date,
         COUNT(*) AS raw_events
  FROM raw_application_logs
  WHERE year = '2026' AND month = '01'
  GROUP BY year, month, day
),
processed_by_day AS (
  SELECT event_date,
         SUM(event_count) AS processed_events
  FROM processed_app_daily_metrics
  WHERE event_date BETWEEN '2026-01-01' AND '2026-01-31'
  GROUP BY event_date
)
SELECT r.log_date,
       r.raw_events,
       p.processed_events,
       r.raw_events - COALESCE(p.processed_events, 0) AS rejected_or_missing
FROM raw_by_day r
LEFT JOIN processed_by_day p ON p.event_date = r.log_date
ORDER BY log_date;


-- =============================================================================
-- Q1b - Volume par jour sur toute la période, depuis les indicateurs
-- journaliers (90 petits fichiers Parquet au lieu de 293 Mo de CSV).
-- Attendu : 90 lignes, 10 000 événements et 12 applications par jour,
-- environ 75 % en prod et 25 % en préprod.
-- =============================================================================
SELECT event_date,
       SUM(event_count) AS events,
       SUM(CASE WHEN environment = 'prod' THEN event_count ELSE 0 END) AS prod_events,
       SUM(CASE WHEN environment = 'preprod' THEN event_count ELSE 0 END) AS preprod_events,
       COUNT(DISTINCT app_id) AS apps
FROM processed_app_daily_metrics
GROUP BY event_date
ORDER BY event_date;


-- =============================================================================
-- Q2a - Applications les plus en erreur (prod, toute la période).
-- Taux recalculés à partir des sommes (somme des erreurs / somme des
-- événements) et non par moyenne des taux journaliers.
-- Lecture : l'écart entre applications est d'environ +/- 0,4 point autour de
-- 8 % de 5xx (attendu : 7,56 % pour mobile-backend à 8,40 % pour
-- ticketing-api). Les données sont générées "plates" : ce classement n'est pas
-- significatif et ne désigne pas une application plus fragile.
-- En revanche, toutes les applications sont à ~92 % de disponibilité pour une
-- cible de 99 % ou 99,5 % : days_below_target = 90 jours pour chacune.
-- =============================================================================
SELECT app_id,
       app_name,
       criticality,
       owner_team_id,
       SUM(event_count) AS events,
       SUM(error_5xx_count) AS errors_5xx,
       ROUND(100 * SUM(error_5xx_count) / SUM(event_count), 2) AS error_5xx_pct,
       ROUND(100 * SUM(error_4xx_count) / SUM(event_count), 2) AS error_4xx_pct,
       ROUND(100 * (1 - SUM(error_5xx_count) / SUM(event_count)), 2) AS availability_pct,
       MAX(availability_target) AS availability_target,
       SUM(CASE WHEN availability_target_met THEN 0 ELSE 1 END) AS days_below_target
FROM processed_app_daily_metrics
WHERE environment = 'prod'
GROUP BY app_id, app_name, criticality, owner_team_id
ORDER BY error_5xx_pct DESC;


-- =============================================================================
-- Q2b - Détail des erreurs 5xx de la dernière semaine (prod), au niveau
-- événement : 7 partitions de processed_events lues sur 90.
-- Montre la répartition par code HTTP et la part des 5xx sans error_code
-- (environ la moitié : c'est le flag qualité missing_error_code).
-- =============================================================================
SELECT app_id,
       SUM(CASE WHEN is_error_5xx THEN 1 ELSE 0 END) AS errors_5xx,
       SUM(CASE WHEN status_code = 500 THEN 1 ELSE 0 END) AS http_500,
       SUM(CASE WHEN status_code = 502 THEN 1 ELSE 0 END) AS http_502,
       SUM(CASE WHEN status_code = 503 THEN 1 ELSE 0 END) AS http_503,
       SUM(CASE WHEN is_error_5xx AND error_code IS NULL THEN 1 ELSE 0 END) AS errors_5xx_without_code
FROM processed_events
WHERE event_date BETWEEN '2026-02-22' AND '2026-02-28'
  AND environment = 'prod'
GROUP BY app_id
ORDER BY errors_5xx DESC;


-- =============================================================================
-- Q3a - Dépassements de SLA par application (prod, toute la période), face
-- au seuil contractuel sla_ms. Le dépassement est recalculé par Spark
-- (response_time_ms > sla_ms), pas repris du champ brut is_sla_breach.
-- Attendu : 29,1 à 30,2 % des requêtes hors SLA selon l'application ; le p95
-- journalier vaut environ 3 fois le seuil (3,1 à 3,3). D'où le choix de ne pas
-- utiliser "p95 > SLA" comme règle d'incident : toutes les heures seraient en
-- alerte.
-- =============================================================================
SELECT app_id,
       criticality,
       sla_ms,
       SUM(event_count) AS events,
       SUM(sla_breach_count) AS sla_breaches,
       ROUND(100 * SUM(sla_breach_count) / SUM(event_count), 2) AS sla_breach_pct,
       ROUND(AVG(p95_response_time_ms), 0) AS avg_daily_p95_ms,
       ROUND(AVG(p95_response_time_ms) / sla_ms, 2) AS p95_to_sla_ratio
FROM processed_app_daily_metrics
WHERE environment = 'prod'
GROUP BY app_id, criticality, sla_ms
ORDER BY sla_breach_pct DESC;


-- =============================================================================
-- Q3b - Ampleur des dépassements sur la dernière semaine (prod) : part des
-- requêtes dans le SLA, jusqu'à 2 fois le SLA, au-delà de 2 fois le SLA
-- (colonne latency_bucket calculée par Spark). 7 partitions lues sur 90.
-- =============================================================================
SELECT app_id,
       sla_ms,
       COUNT(*) AS events,
       ROUND(100 * SUM(CASE WHEN latency_bucket = 'within_sla' THEN 1 ELSE 0 END) / COUNT(*), 1) AS within_sla_pct,
       ROUND(100 * SUM(CASE WHEN latency_bucket = 'up_to_2x_sla' THEN 1 ELSE 0 END) / COUNT(*), 1) AS up_to_2x_sla_pct,
       ROUND(100 * SUM(CASE WHEN latency_bucket = 'over_2x_sla' THEN 1 ELSE 0 END) / COUNT(*), 1) AS over_2x_sla_pct,
       MAX(sla_overshoot_ms) AS max_overshoot_ms
FROM processed_events
WHERE event_date BETWEEN '2026-02-22' AND '2026-02-28'
  AND environment = 'prod'
GROUP BY app_id, sla_ms
ORDER BY over_2x_sla_pct DESC;


-- =============================================================================
-- Q3c - Incidents les plus graves : d'abord ceux qui dépassent le RTO
-- (60 min), puis les plus longs. evidence_path pointe vers la partition HDFS
-- des événements qui prouvent l'incident.
-- Attendu : ~186 incidents au total, dont 7 de 2 heures (rto_breached = true,
-- sévérité P1), par exemple datalake-ingest#2026011210.
-- =============================================================================
SELECT incident_id,
       app_id,
       criticality,
       severity,
       trigger_type,
       start_ts,
       end_ts,
       duration_minutes,
       rto_minutes,
       rto_breached,
       event_count,
       ROUND(100 * max_error_5xx_rate, 1) AS max_5xx_pct,
       ROUND(100 * max_sla_breach_rate, 1) AS max_breach_pct,
       evidence_path
FROM processed_incidents
ORDER BY rto_breached DESC, duration_minutes DESC, max_5xx_pct DESC, incident_id
LIMIT 20;


-- =============================================================================
-- Q3d - Synthèse des incidents par application : nombre, sévérités, minutes
-- cumulées et dépassements de RTO. P1 = application critique ou durée > RTO,
-- P2 = application high, P3 = autres.
-- =============================================================================
SELECT app_id,
       criticality,
       COUNT(*) AS incidents,
       SUM(CASE WHEN severity = 'P1' THEN 1 ELSE 0 END) AS p1_incidents,
       SUM(CASE WHEN severity = 'P2' THEN 1 ELSE 0 END) AS p2_incidents,
       SUM(CASE WHEN severity = 'P3' THEN 1 ELSE 0 END) AS p3_incidents,
       SUM(CASE WHEN rto_breached THEN 1 ELSE 0 END) AS rto_breached_incidents,
       SUM(duration_minutes) AS total_incident_minutes,
       MIN(start_ts) AS first_incident_start,
       MAX(start_ts) AS last_incident_start
FROM processed_incidents
GROUP BY app_id, criticality
ORDER BY incidents DESC, app_id;


-- =============================================================================
-- Q4a - Indicateurs par équipe et environnement sur toute la période.
-- L'équipe est celle du référentiel (owner_team_id), pas le team_id du log.
-- incident_window_count ne concerne que la prod (fenêtres d'incident = prod).
-- =============================================================================
SELECT team_id,
       team_name,
       environment,
       SUM(event_count) AS events,
       ROUND(100 * SUM(error_5xx_count) / SUM(event_count), 2) AS error_5xx_pct,
       ROUND(100 * SUM(sla_breach_count) / SUM(event_count), 2) AS sla_breach_pct,
       ROUND(100 * SUM(critical_app_event_count) / SUM(event_count), 1) AS critical_app_event_pct,
       SUM(incident_window_count) AS incident_windows
FROM processed_team_daily_metrics
GROUP BY team_id, team_name, environment
ORDER BY team_id, environment;


-- =============================================================================
-- Q4b - Budget de run par équipe rapporté au volume traité (indicatif).
-- Période : 2026 uniquement (filtre de partition), car le référentiel ne
-- contient que le budget 2026 ; les lignes de décembre 2025 portent
-- budget_year_mismatch = true et sont exclues.
-- Le budget est porté par l'équipe, pas par l'environnement : la CTE ramène
-- d'abord à une ligne par équipe et par jour (MAX du budget journalier, qui
-- est identique sur les lignes prod et préprod) pour ne pas le compter deux fois.
-- run_cost_per_1k_events = budget de run de la période / milliers d'événements.
-- =============================================================================
WITH team_day AS (
  SELECT team_id,
         team_name,
         event_date,
         SUM(event_count) AS events,
         SUM(error_5xx_count) AS errors_5xx,
         SUM(incident_window_count) AS incident_windows,
         MAX(currency) AS currency,
         MAX(annual_budget) AS annual_budget,
         MAX(run_budget) AS run_budget,
         MAX(run_budget_ratio) AS run_budget_ratio,
         MAX(daily_run_budget) AS daily_run_budget
  FROM processed_team_daily_metrics
  WHERE event_date BETWEEN '2026-01-01' AND '2026-12-31'
  GROUP BY team_id, team_name, event_date
)
SELECT team_id,
       team_name,
       currency,
       annual_budget,
       run_budget,
       run_budget_ratio,
       COUNT(*) AS day_count,
       SUM(events) AS events,
       ROUND(100 * SUM(errors_5xx) / SUM(events), 2) AS error_5xx_pct,
       SUM(incident_windows) AS incident_windows,
       ROUND(SUM(daily_run_budget), 0) AS run_budget_over_period,
       ROUND(SUM(daily_run_budget) / (SUM(events) / 1000.0), 2) AS run_cost_per_1k_events
FROM team_day
GROUP BY team_id, team_name, currency, annual_budget, run_budget, run_budget_ratio
ORDER BY run_cost_per_1k_events DESC;


-- =============================================================================
-- Q5a - Derniers runs Spark : statut, lien YARN (yarn_application_id), durée,
-- volumes. Réconciliation : input_rows doit être égal à valid_rows +
-- rejected_rows (unaccounted_rows = 0), sinon des lignes ont été perdues.
-- Attendu sur les données fournies : 900 000 lignes lues, 0 rejet.
-- =============================================================================
SELECT run_id,
       status,
       yarn_application_id,
       master,
       deploy_mode,
       start_date,
       end_date,
       started_at,
       ROUND(duration_seconds, 1) AS duration_s,
       input_partition_count,
       input_rows,
       valid_rows,
       rejected_rows,
       flagged_rows,
       input_rows - valid_rows - rejected_rows AS unaccounted_rows,
       incident_count
FROM audit_runs
ORDER BY started_at DESC
LIMIT 10;


-- =============================================================================
-- Q5b - Contrôles qualité du dernier run exploitable (statut différent de
-- FAILED, donc avec contrôles écrits). Une ligne par règle REJECT, FLAG et
-- CHECK. Attendu : REJECT tous à 0 ; FLAG event_before_deployment = 428 554 et
-- missing_error_code = 89 761 ; CHECK day_content_fingerprint en WARN
-- (59 jours partagent leur contenu avec un autre jour : jeu recopié).
-- =============================================================================
SELECT q.run_id,
       q.rule_type,
       q.rule_id,
       q.status,
       q.affected_rows,
       q.total_rows,
       ROUND(100 * q.ratio, 3) AS ratio_pct,
       q.description
FROM audit_quality_checks q
JOIN (
  SELECT run_id
  FROM audit_runs
  WHERE status <> 'FAILED'
  ORDER BY started_at DESC
  LIMIT 1
) latest_run ON q.run_id = latest_run.run_id
ORDER BY rule_type, rule_id;


-- =============================================================================
-- Q5c - Rejets par run et par raison (une ligne rejetée peut cumuler
-- plusieurs raisons : explode du tableau rejection_reasons).
-- Attendu sur les données fournies : aucune ligne (0 rejet, dossier vide).
-- Les lignes invalides des tests (scripts/local_test.sh) remplissent ce
-- tableau avec les valeurs brutes d'origine et le fichier source.
-- =============================================================================
SELECT run_id,
       reason,
       COUNT(*) AS rejected_rows,
       MIN(source_file) AS example_source_file
FROM audit_rejects
LATERAL VIEW explode(rejection_reasons) rr AS reason
GROUP BY run_id, reason
ORDER BY run_id DESC, rejected_rows DESC;


-- =============================================================================
-- Q5d - Explication du flag le plus fréquent (event_before_deployment) :
-- tous les déploiements datent de janvier 2026 alors que les logs commencent
-- en décembre 2025. Attendu : ~47,6 % des événements avant leur déploiement.
-- =============================================================================
SELECT app_id,
       COUNT(*) AS deployments,
       MIN(deployed_at) AS first_deployed_at,
       MIN(first_event_ts) AS first_event_ts,
       SUM(event_count) AS events,
       SUM(events_before_deployment) AS events_before_deployment,
       ROUND(100 * SUM(events_before_deployment) / SUM(event_count), 1) AS before_deployment_pct
FROM processed_deployment_metrics
GROUP BY app_id
ORDER BY before_deployment_pct DESC, app_id;


-- =============================================================================
-- Q5e - Traçabilité : chemins HDFS produits par le dernier run exploitable
-- (explode de la colonne MAP output_paths). Hive refuse un JOIN dans le même
-- bloc qu'un LATERAL VIEW (erreur 10085) : le dépliage est fait dans une
-- sous-requête, puis joint au dernier run.
-- =============================================================================
SELECT o.run_id,
       o.output_name,
       o.output_path
FROM (
  SELECT r.run_id, p.output_name, p.output_path
  FROM audit_runs r
  LATERAL VIEW explode(r.output_paths) p AS output_name, output_path
) o
JOIN (
  SELECT run_id
  FROM audit_runs
  WHERE status <> 'FAILED'
  ORDER BY started_at DESC
  LIMIT 1
) latest_run ON o.run_id = latest_run.run_id
ORDER BY output_name;


-- =============================================================================
-- Q5f - Ingestion : fichiers chargés par chargement HDFS (manifeste écrit par
-- scripts/01_load_hdfs.sh). Une ligne par fichier réellement chargé : au
-- premier chargement, 90 logs + 6 référentiels ; un rechargement ne réécrit
-- jamais un fichier déjà présent dans raw.
-- =============================================================================
SELECT load_id,
       COUNT(*) AS files,
       SUM(size_bytes) AS total_bytes,
       SUM(line_count) AS total_lines,
       MIN(loaded_at) AS first_loaded_at,
       MAX(loaded_at) AS last_loaded_at,
       MAX(loaded_by) AS loaded_by
FROM audit_ingestion_manifest
GROUP BY load_id
ORDER BY load_id;


-- =============================================================================
-- Q5g - Preuve "partitions Hive = dossiers HDFS" : derniers contrôles écrits
-- par scripts/03_create_hive.sh. Attendu : status OK, 90 = 90 par table.
-- =============================================================================
SELECT check_date,
       check_ts,
       table_name,
       hive_partition_count,
       hdfs_dir_count,
       status,
       `comment`
FROM audit_hive_partition_checks
ORDER BY check_ts DESC, table_name
LIMIT 20;
