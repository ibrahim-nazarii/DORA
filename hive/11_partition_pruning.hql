-- =============================================================================
-- 11_partition_pruning.hql - Requête filtrée par partition contre requête
-- non filtrée, et correspondance partitions Hive / dossiers HDFS
-- -----------------------------------------------------------------------------
-- Variables : db
--
-- Ce que le jury doit voir :
--   1. une partition Hive = un dossier HDFS (SHOW PARTITIONS, DESCRIBE
--      FORMATTED ... PARTITION -> ligne "Location") ;
--   2. avec un filtre sur les colonnes de partition, Hive ne lit que les
--      dossiers concernés, décidé à la compilation (EXPLAIN DEPENDENCY ->
--      liste "input_partitions") ;
--   3. sans ce filtre, Hive lit les 90 partitions : en A4, pour exactement le
--      même résultat ; en B4, parce que app_id n'est pas une partition.
--
-- Partie A : raw_application_logs (CSV, partitions year/month/day)
-- Partie B : processed_events (Parquet, partition event_date)
--
-- Côté HDFS, dans un terminal, pour comparer :
--   hdfs dfs -ls <base>/raw/application_logs/year=2026/month=01
--   hdfs dfs -ls <base>/processed/events | head
-- =============================================================================

USE ${hivevar:db};

-- Lecture réelle des fichiers (pas de réponse tirée des statistiques).
SET hive.compute.query.using.stats=false;


-- =============================================================================
-- PARTIE A - raw_application_logs
-- =============================================================================

-- A1. Partitions de janvier 2026 (spécification partielle) : 31 lignes
--     year=2026/month=01/day=01 ... day=31, une par dossier HDFS.
SHOW PARTITIONS raw_application_logs PARTITION (year='2026', month='01');

-- A2. Emplacement HDFS d'une partition : ligne "Location:"
--     -> .../datalake/raw/application_logs/year=2026/month=01/day=15
DESCRIBE FORMATTED raw_application_logs PARTITION (year='2026', month='01', day='15');

-- A3. AVEC filtre de partition (year/month/day).
--     EXPLAIN DEPENDENCY : input_partitions contient UNE seule partition.
--     EXPLAIN : le plan ne garde pas de filtre sur year/month/day (résolu à
--     la compilation) ; comparer la ligne Statistics (Data size) du TableScan
--     avec celle de A4 : une partition de 3,3 Mo contre 90.
EXPLAIN DEPENDENCY
SELECT app_id,
       COUNT(*) AS events,
       SUM(CASE WHEN status_code >= 500 THEN 1 ELSE 0 END) AS errors_5xx
FROM raw_application_logs
WHERE year = '2026' AND month = '01' AND day = '15'
GROUP BY app_id;

EXPLAIN
SELECT app_id,
       COUNT(*) AS events,
       SUM(CASE WHEN status_code >= 500 THEN 1 ELSE 0 END) AS errors_5xx
FROM raw_application_logs
WHERE year = '2026' AND month = '01' AND day = '15'
GROUP BY app_id;

-- Exécution (rapide). Attendu : 12 lignes, 10 000 événements au total,
-- ex. payment-api 835 événements dont 58 erreurs 5xx.
SELECT app_id,
       COUNT(*) AS events,
       SUM(CASE WHEN status_code >= 500 THEN 1 ELSE 0 END) AS errors_5xx
FROM raw_application_logs
WHERE year = '2026' AND month = '01' AND day = '15'
GROUP BY app_id
ORDER BY app_id;

-- A4. SANS filtre de partition : même journée, mais filtrée sur la colonne
--     de DONNÉES event_date (présente dans le CSV) au lieu des colonnes de
--     partition. Le résultat est identique, mais Hive ne peut pas savoir à
--     l'avance quels fichiers contiennent cette date : il les lit tous.
--     EXPLAIN DEPENDENCY : input_partitions liste les 90 partitions.
--     EXPLAIN : un "Filter Operator" sur event_date appliqué ligne à ligne,
--     après lecture des 900 000 lignes.
EXPLAIN DEPENDENCY
SELECT app_id,
       COUNT(*) AS events,
       SUM(CASE WHEN status_code >= 500 THEN 1 ELSE 0 END) AS errors_5xx
FROM raw_application_logs
WHERE event_date = '2026-01-15'
GROUP BY app_id;

EXPLAIN
SELECT app_id,
       COUNT(*) AS events,
       SUM(CASE WHEN status_code >= 500 THEN 1 ELSE 0 END) AS errors_5xx
FROM raw_application_logs
WHERE event_date = '2026-01-15'
GROUP BY app_id;

-- /!\ REQUÊTE LENTE, VOLONTAIRE : lecture des 90 fichiers CSV (293 Mo).
--     Compter 1 à 3 minutes dans Docker (job MapReduce sur YARN), contre
--     quelques secondes pour A3. Même résultat que A3.
SELECT app_id,
       COUNT(*) AS events,
       SUM(CASE WHEN status_code >= 500 THEN 1 ELSE 0 END) AS errors_5xx
FROM raw_application_logs
WHERE event_date = '2026-01-15'
GROUP BY app_id
ORDER BY app_id;


-- =============================================================================
-- PARTIE B - processed_events (Parquet, partition event_date)
-- =============================================================================

-- B1. Les 90 partitions event_date=YYYY-MM-DD, une par dossier écrit par Spark.
SHOW PARTITIONS processed_events;

-- B2. Emplacement HDFS d'une partition : ligne "Location:"
--     -> .../datalake/processed/events/event_date=2026-01-15
--     Un seul fichier Parquet par dossier (numFiles dans "Partition
--     Parameters", ou hdfs dfs -ls sur le chemin affiché).
DESCRIBE FORMATTED processed_events PARTITION (event_date='2026-01-15');

-- B3. AVEC filtre de partition : une application sur une journée.
--     EXPLAIN DEPENDENCY : une seule partition dans input_partitions.
EXPLAIN DEPENDENCY
SELECT app_id,
       COUNT(*) AS events,
       SUM(CASE WHEN is_error_5xx THEN 1 ELSE 0 END) AS errors_5xx,
       ROUND(AVG(response_time_ms), 1) AS avg_response_time_ms
FROM processed_events
WHERE event_date = '2026-01-15'
  AND app_id = 'payment-api'
GROUP BY app_id;

EXPLAIN
SELECT app_id,
       COUNT(*) AS events,
       SUM(CASE WHEN is_error_5xx THEN 1 ELSE 0 END) AS errors_5xx,
       ROUND(AVG(response_time_ms), 1) AS avg_response_time_ms
FROM processed_events
WHERE event_date = '2026-01-15'
  AND app_id = 'payment-api'
GROUP BY app_id;

-- Attendu : payment-api, 835 événements, 58 erreurs 5xx, 244,4 ms en moyenne.
SELECT app_id,
       COUNT(*) AS events,
       SUM(CASE WHEN is_error_5xx THEN 1 ELSE 0 END) AS errors_5xx,
       ROUND(AVG(response_time_ms), 1) AS avg_response_time_ms
FROM processed_events
WHERE event_date = '2026-01-15'
  AND app_id = 'payment-api'
GROUP BY app_id;

-- B4. SANS filtre de partition : la même agrégation filtrée sur app_id seul.
--     app_id n'est pas une colonne de partition (choix : partitionnement par
--     date uniquement) -> les 90 partitions sont lues (EXPLAIN DEPENDENCY).
--     Parquet limite les dégâts (seules les colonnes utiles sont lues), mais
--     les 90 fichiers sont ouverts. Résultat : toute la période, tous
--     environnements confondus (attendu : 74 785 événements, 6 247 erreurs 5xx).
EXPLAIN DEPENDENCY
SELECT app_id,
       COUNT(*) AS events,
       SUM(CASE WHEN is_error_5xx THEN 1 ELSE 0 END) AS errors_5xx,
       ROUND(AVG(response_time_ms), 1) AS avg_response_time_ms
FROM processed_events
WHERE app_id = 'payment-api'
GROUP BY app_id;

EXPLAIN
SELECT app_id,
       COUNT(*) AS events,
       SUM(CASE WHEN is_error_5xx THEN 1 ELSE 0 END) AS errors_5xx,
       ROUND(AVG(response_time_ms), 1) AS avg_response_time_ms
FROM processed_events
WHERE app_id = 'payment-api'
GROUP BY app_id;

-- /!\ REQUÊTE PLUS LENTE, VOLONTAIRE : 90 fichiers Parquet ouverts.
SELECT app_id,
       COUNT(*) AS events,
       SUM(CASE WHEN is_error_5xx THEN 1 ELSE 0 END) AS errors_5xx,
       ROUND(AVG(response_time_ms), 1) AS avg_response_time_ms
FROM processed_events
WHERE app_id = 'payment-api'
GROUP BY app_id;
