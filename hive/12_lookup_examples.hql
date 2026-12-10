-- =============================================================================
-- 12_lookup_examples.hql - Recherches ciblées dans Hive
-- -----------------------------------------------------------------------------
-- Variables : db
--
-- Montre comment retrouver vite un élément précis SANS parcourir les 90 jours :
--   A. une requête par request_id : l'identifiant contient sa date, qui donne
--      la partition à lire (1 fichier sur 90) ;
--   B. un incident par identifiant, puis les incidents d'une application sur
--      une période ;
--   C. le retour aux événements qui prouvent l'incident : une application, une
--      journée, quelques heures (consultation courte d'une application).
--
-- Hive lit toujours un fichier entier de la partition (10 000 lignes) : c'est
-- rapide mais pas instantané. Pour une réponse en millisecondes, HBase garde
-- les erreurs 5xx (table error_requests) et les incidents (table incidents)
-- avec un lien vers la même partition HDFS (voir hbase/02_demo_lookups.rb).
--
-- Exemples réels tirés des données fournies.
-- =============================================================================

USE ${hivevar:db};

-- Lecture réelle des fichiers (pas de réponse tirée des statistiques).
SET hive.compute.query.using.stats=false;


-- =============================================================================
-- A. Recherche par request_id
-- -----------------------------------------------------------------------------
-- Format : req-YYYYMMDD-NNNNNNNN. La date est extraite de l'identifiant
-- (vérifié sur les 900 000 lignes : elle est toujours égale à event_date) :
--   'req-20260115-00000711' -> caractères 5 à 12 = 20260115
--                           -> event_date = '2026-01-15'
-- Le filtre sur event_date limite la lecture à une partition ; le filtre sur
-- request_id seul obligerait à lire les 90 (voir 11_partition_pruning.hql).
-- Requête choisie : une erreur 502 TIMEOUT de payment-api en prod.
-- =============================================================================

-- A1. Preuve : une seule partition lue.
EXPLAIN DEPENDENCY
SELECT request_id
FROM processed_events
WHERE event_date = '2026-01-15'
  AND request_id = 'req-20260115-00000711';

-- A2. Dans la zone processed (événement enrichi : SLA, déploiement, flags).
-- Attendu : 1 ligne, 2026-01-15 21:00:54, payment-api, prod, /checkout, 502,
-- TIMEOUT, 646 ms pour un SLA de 250 ms, dep-payment-api-002 (v2.0.4).
SELECT event_date,
       event_ts,
       request_id,
       event_id,
       app_id,
       environment,
       endpoint,
       status_code,
       error_code,
       severity,
       response_time_ms,
       sla_ms,
       latency_bucket,
       deployment_id,
       build_version,
       trace_id,
       dq_flags
FROM processed_events
WHERE event_date = '2026-01-15'
  AND request_id = 'req-20260115-00000711';

-- A3. La même ligne dans la zone raw (valeurs d'origine, non modifiées),
-- en ciblant le dossier year=2026/month=01/day=15.
SELECT year, month, day,
       event_ts,
       request_id,
       app_id,
       environment,
       status_code,
       error_code,
       response_time_ms,
       is_sla_breach
FROM raw_application_logs
WHERE year = '2026' AND month = '01' AND day = '15'
  AND request_id = 'req-20260115-00000711';


-- =============================================================================
-- B. Recherche d'incidents
-- -----------------------------------------------------------------------------
-- incident_id = <app_id>#<yyyyMMddHH du début> : déterministe, donc stable
-- d'un run à l'autre (rejouer le traitement ne crée pas de doublon).
-- processed_incidents est petite (~190 lignes, 1 fichier) : pas de partition.
-- =============================================================================

-- B1. Un incident par identifiant.
-- Attendu : datalake-ingest (high), 2026-01-12 10:00 -> 12:00, 2 fenêtres,
-- 120 min > RTO 60 min (rto_breached = true, sévérité P1), ERROR_RATE,
-- 58 événements dont 15 erreurs 5xx, pic à 26,7 % de 5xx.
SELECT incident_id,
       app_id,
       criticality,
       severity,
       trigger_type,
       start_ts,
       end_ts,
       duration_minutes,
       window_count,
       event_count,
       error_5xx_count,
       ROUND(100 * max_error_5xx_rate, 1) AS max_5xx_pct,
       rto_minutes,
       rto_breached,
       status,
       evidence_path,
       detected_run_id
FROM processed_incidents
WHERE incident_id = 'datalake-ingest#2026011210';

-- B2. Incidents d'une application sur une période (janvier 2026).
-- Attendu pour payment-api : 4 incidents d'une heure (24/01 13h, 26/01 0h,
-- 26/01 3h, 30/01 13h), sévérité P1 (application critique).
SELECT incident_id,
       start_ts,
       end_ts,
       duration_minutes,
       severity,
       trigger_type,
       ROUND(100 * max_error_5xx_rate, 1) AS max_5xx_pct,
       ROUND(100 * max_sla_breach_rate, 1) AS max_breach_pct,
       rto_breached
FROM processed_incidents
WHERE app_id = 'payment-api'
  AND incident_date BETWEEN '2026-01-01' AND '2026-01-31'
ORDER BY start_ts;


-- =============================================================================
-- C. Retour aux preuves : événements de l'incident B1
-- -----------------------------------------------------------------------------
-- evidence_path de l'incident = .../processed/events/event_date=2026-01-12 :
-- on lit cette seule partition, filtrée sur l'application, la prod et les
-- heures autour de l'incident.
-- =============================================================================

-- C1. Profil horaire autour de l'incident (9h -> 12h).
-- Attendu : 9h 4,5 % ; 10h 25,0 % (7/28, pile au seuil) ; 11h 26,7 % (8/30) ;
-- 12h 16,0 % -> seules 10h et 11h sont des fenêtres d'incident.
SELECT event_hour,
       COUNT(*) AS events,
       SUM(CASE WHEN is_error_5xx THEN 1 ELSE 0 END) AS errors_5xx,
       ROUND(100 * SUM(CASE WHEN is_error_5xx THEN 1 ELSE 0 END) / COUNT(*), 1) AS error_5xx_pct,
       ROUND(100 * SUM(CASE WHEN is_sla_breach_calc THEN 1 ELSE 0 END) / COUNT(*), 1) AS sla_breach_pct
FROM processed_events
WHERE event_date = '2026-01-12'
  AND app_id = 'datalake-ingest'
  AND environment = 'prod'
  AND event_hour BETWEEN 9 AND 12
GROUP BY event_hour
ORDER BY event_hour;

-- C2. Les requêtes en erreur 5xx pendant l'incident (attendu : 15 lignes),
-- avec request_id (clé de recherche HBase) et version déployée.
SELECT event_ts,
       request_id,
       status_code,
       error_code,
       response_time_ms,
       deployment_id,
       build_version
FROM processed_events
WHERE event_date = '2026-01-12'
  AND app_id = 'datalake-ingest'
  AND environment = 'prod'
  AND event_hour IN (10, 11)
  AND is_error_5xx
ORDER BY event_ts;
