# 09 — Démonstration : reproduire les preuves

Ce document liste, pour chaque point du projet, la commande qui le démontre et
le résultat attendu sur les données fournies. Les valeurs ont été relevées sur
l'image Docker du cours le 10/12/2026 ; le traitement étant déterministe, un
autre run doit donner les mêmes volumes (seuls les `run_id` et les durées
changent).

Prérequis : la chaîne complète a été exécutée (`scripts/run_all.sh docker`,
≈ 5 min 30). Les commandes sont celles de Docker (utilisateur `hadoop`, base
Hive et namespace HBase `dora08_hadoop`). Sur le cluster, remplacer `docker`
par `cluster`, `hadoop` par `nom.prenom` dans les chemins et `dora08_hadoop`
par `dora08_nom_prenom`.

Requêtes Hive : dans `beeline -u 'jdbc:hive2://localhost:10000/default;auth=noSasl' -n hadoop -i hive/00_settings_docker.hql`,
après `USE dora08_hadoop;`. Commandes HBase : dans `hbase shell`.

## 1. Zones HDFS et intégrité des données brutes

```bash
hdfs dfs -ls /user/hadoop/datalake
hdfs dfs -count /user/hadoop/datalake/raw/application_logs /user/hadoop/datalake/processed/events
hdfs dfs -cat '/user/hadoop/datalake/audit/ingestion_manifest/load_id=*/manifest.csv' | head -3
```

Attendu : les zones `raw`, `reference`, `processed` et `audit` ; 90 fichiers
bruts (292,7 Mo) et 90 dossiers `event_date=…` contenant chacun un fichier
Parquet ; un manifeste de 96 lignes (90 journaux et 6 référentiels) avec
taille, nombre de lignes, empreinte SHA-256 et checksum HDFS. Relancer
`scripts/01_load_hdfs.sh docker` ne charge rien : les 96 fichiers sont
signalés « déjà présents, jamais écrasés ».

## 2. Retraitement d'une seule journée

```bash
scripts/02_run_spark.sh docker --start-date 2026-01-15 --end-date 2026-01-15
```

Attendu : statut `SUCCESS`, 10 000 lignes lues, 0 rejetée, 186 incidents
(recalculés sur tout l'historique), en ≈ 35 s. Seul le dossier
`processed/events/event_date=2026-01-15` est réécrit ; les 89 autres dates
gardent leur fichier et leur date de modification.

Le run crée un dossier `run_id=…` dans les tables d'audit ; le déclarer à
Hive avant de les interroger :

```sql
MSCK REPAIR TABLE audit_runs SYNC PARTITIONS;
MSCK REPAIR TABLE audit_quality_checks SYNC PARTITIONS;
```

## 3. Contrôles qualité

```sql
SELECT rule_id, rule_type, affected_rows, total_rows, status
FROM audit_quality_checks
WHERE run_id = '<run_id du run complet>' AND status <> 'OK';
```

Attendu : trois lignes `WARN` — `event_before_deployment` (428 554 sur
900 000), `missing_error_code` (89 761) et `day_content_fingerprint` (59 jours
sur 90 recopiés). Les 29 règles de rejet sont à 0 ; elles sont vérifiées par
les tests (`spark/tests/`, 80 tests).

## 4. Partitions Hive et dossiers HDFS

```sql
SELECT table_name, hive_partition_count, hdfs_dir_count, status
FROM audit_hive_partition_checks;
DESCRIBE FORMATTED processed_events PARTITION (event_date='2026-01-15');
```

```bash
hdfs dfs -ls /user/hadoop/datalake/processed/events/event_date=2026-01-15
```

Attendu : 90 partitions Hive pour 90 dossiers HDFS et statut `OK` pour
`raw_application_logs`, `processed_events`, `processed_app_daily_metrics` et
`processed_team_daily_metrics` ; la ligne `Location` désigne le dossier listé
par `hdfs dfs -ls`.

## 5. Élagage de partitions (*partition pruning*)

```sql
EXPLAIN DEPENDENCY
SELECT COUNT(*) FROM processed_events WHERE app_id = 'payment-api';
EXPLAIN DEPENDENCY
SELECT COUNT(*) FROM processed_events
WHERE event_date = '2026-01-15' AND app_id = 'payment-api';
```

Attendu : 90 partitions dans `input_partitions` sans filtre de date, une seule
avec. Les requêtes complètes de `hive/11_partition_pruning.hql` mesurent la
différence : 17,2 s contre 1,6 s sur `processed_events`, 27,6 s contre 3,9 s
sur `raw_application_logs`.

## 6. Indicateurs et incidents

```sql
SELECT app_id,
       SUM(error_5xx_count) / SUM(event_count) AS taux_5xx,
       SUM(error_4xx_count) / SUM(event_count) AS taux_4xx
FROM processed_app_daily_metrics
WHERE environment = 'prod'
GROUP BY app_id
ORDER BY taux_5xx DESC;

SELECT incident_id, start_ts, duration_minutes, severity, trigger_type, rto_breached
FROM processed_incidents
ORDER BY duration_minutes DESC, start_ts
LIMIT 5;
```

Attendu : un taux de 5xx de 8,40 % (`ticketing-api`) à 7,56 %
(`mobile-backend`) — écart non significatif, voir
[07-analyse-des-resultats.md](07-analyse-des-resultats.md) ; en tête des
incidents, des incidents de 120 minutes, `P1`, `rto_breached = true`
(`datalake-ingest#2025120210`, `fraud-detector#2025121201`, …). Les requêtes
de l'énoncé sont regroupées dans `hive/10_analyses.hql`.

## 7. Accès par clé dans HBase

```ruby
list_namespace_tables 'dora08_hadoop'
get 'dora08_hadoop:incidents', 'payment-api#2026022013'
scan 'dora08_hadoop:incidents', {STARTROW => 'payment-api#', STOPROW => 'payment-api$', LIMIT => 5}
get 'dora08_hadoop:app_status', 'payment-api', {COLUMN => 'state:status', VERSIONS => 7}
require 'digest'
rid = 'req-20260220-00000282'
get 'dora08_hadoop:error_requests', Digest::MD5.hexdigest(rid)[0, 2] + '#' + rid
scan 'dora08_hadoop:sla_breaches_recent', {STARTROW => 'payment-api#', STOPROW => 'payment-api$', LIMIT => 5}
```

Attendu : l'incident `payment-api#2026022013` (P1, `ERROR_RATE`, 60 min,
22 événements dont 6 en 5xx, `links:evidence_path` vers
`…/processed/events/event_date=2026-02-20`) ; les 13 incidents de
`payment-api` dans l'ordre chronologique ; 7 versions quotidiennes du statut
(du 22 au 28/02/2026) ; la requête `req-20260220-00000282` (sel `85`, réponse
500 `DEPENDENCY_DOWN`) ; les dépassements du 28/02/2026, du plus récent au plus
ancien. Chaque recherche répond en ≈ 15 ms. Volumes : 186, 12, 71 619 et
15 666 lignes, soit ≈ 87 000 lignes pour 900 000 événements.

## 8. Traçabilité de bout en bout

```bash
hdfs dfs -ls /user/hadoop/datalake/processed/events/event_date=2026-02-20
```

```sql
SELECT run_id, status, start_date, end_date, input_rows, rejected_rows,
       incident_count, yarn_application_id
FROM audit_runs ORDER BY run_id DESC LIMIT 2;

SELECT event_date, run_id, COUNT(*) AS nb
FROM processed_events
WHERE event_date IN ('2026-01-14', '2026-01-15')
GROUP BY event_date, run_id;
```

Attendu : le dossier désigné par `evidence_path` existe ; `audit_runs` donne
le run d'une journée (10 000 lignes, dates du 15/01/2026) et le run complet
(900 000 lignes), chacun avec son identifiant YARN ; le 15 janvier porte le
`run_id` du run d'une journée, le 14 celui du run complet.

## 9. Version automatique

```bash
scripts/05_demo.sh docker --quick      # dernier run, incidents hors RTO, recherches HBase (≈ 10 s)
scripts/05_demo.sh docker --pruning    # hive/10_analyses.hql, hive/11_partition_pruning.hql puis recherches HBase (≈ 3 min)
```
