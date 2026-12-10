# 04 — Modèle Hive

Décision liée : [D11](00-decisions.md#d11--modèle-hive).

## 1. Base et exécution

- Base : `dora08_<id>` (`dora08_hadoop` dans Docker ; sur le cluster,
  l'identifiant `nom.prenom` devient `nom_prenom`).
- Emplacement de la base : `/user/<id>/hive/dora08_<id>.db` (ne contient
  aucune donnée : toutes les tables sont externes).
- Connexion : `jdbc:hive2://localhost:10000/default;auth=noSasl` (depuis le
  conteneur ou depuis le gateway).
- Les fichiers `hive/*.hql` sont paramétrés par `--hivevar db=…`,
  `--hivevar base=…` et `--hivevar db_location=…` ;
  `scripts/03_create_hive.sh docker|cluster` les exécute dans l'ordre 01 → 06.
- Dans Docker, Hive s'exécute en MapReduce. `hive/00_settings_docker.hql`
  (passé avec `-i`) active `hive.exec.mode.local.auto` pour exécuter les
  petites requêtes sans passer par YARN.
- Deux contraintes de Hive 4 sur MapReduce, constatées lors du premier run
  Docker et corrigées dans `10_analyses.hql` :
  - `SET hive.auto.convert.join=false` : la conversion automatique en *map
    join* lance une tâche locale (`MapredLocalTask`) dans une JVM séparée,
    qui échoue dans l'image du cours ; les jointures s'exécutent donc en
    jointure MapReduce classique, sans surcoût notable sur des référentiels
    de quelques lignes. Le réglage est dans le fichier de requêtes (et non
    dans le fichier propre à Docker) car le cluster utilise le même moteur ;
  - un `LATERAL VIEW` ne peut pas figurer dans le même bloc qu'un `JOIN`
    (erreur 10085) : le dépliage de `output_paths` (Q5e) est fait dans une
    sous-requête.

## 2. Tables

Toutes les tables sont **externes** : `DROP TABLE` supprime la définition,
jamais les fichiers. Les scripts font `DROP TABLE IF EXISTS` puis `CREATE`,
ce qui les rend rejouables.

| Fichier | Table | Format | Emplacement (`B = /user/<id>/datalake`) | Partitions |
|---|---|---|---|---|
| `02_raw_tables.hql` | `raw_application_logs` | TEXTFILE (CSV, en-tête ignoré) | `B/raw/application_logs` | `year`, `month`, `day` (90) |
| `03_reference_tables.hql` | `ref_applications`, `ref_teams`, `ref_team_budgets`, `ref_services`, `ref_sla_contracts`, `ref_deployments` | TEXTFILE | `B/reference/<nom>` | aucune |
| `04_processed_tables.hql` | `processed_events` | PARQUET | `B/processed/events` | `event_date` (90) |
| | `processed_app_daily_metrics` | PARQUET | `B/processed/app_daily_metrics` | `event_date` (90) |
| | `processed_team_daily_metrics` | PARQUET | `B/processed/team_daily_metrics` | `event_date` (90) |
| | `processed_incidents` | PARQUET | `B/processed/incidents` | aucune |
| | `processed_deployment_metrics` | PARQUET | `B/processed/deployment_metrics` | aucune |
| `05_audit_tables.hql` | `audit_rejects` | PARQUET | `B/audit/rejects` | `run_id` |
| | `audit_quality_checks` | PARQUET | `B/audit/quality_checks` | `run_id` |
| | `audit_runs` | PARQUET | `B/audit/runs` | `run_id` |
| | `audit_ingestion_manifest` | TEXTFILE (CSV) | `B/audit/ingestion_manifest` | `load_id` |
| | `audit_hive_partition_checks` | TEXTFILE (CSV) | `B/audit/hive_partition_checks` | `check_date` |

Les exports TSV pour HBase et le résumé JSON ne sont pas exposés : ils
doublonnent des tables existantes.

Correspondance des types Spark → Hive : `string` → `STRING`, `int` → `INT`,
`bigint` → `BIGINT`, `double` → `DOUBLE`, `boolean` → `BOOLEAN`, `timestamp` →
`TIMESTAMP` (INT96, format par défaut de Spark, lu nativement par Hive),
`array<string>` → `ARRAY<STRING>`, `map<…>` → `MAP<…>`. Les colonnes des
tables Parquet sont déclarées dans le même ordre et avec les mêmes noms que
les fichiers ; la colonne de partition n'apparaît que dans `PARTITIONED BY`.

La table `raw_application_logs` est typée (`status_code INT`,
`is_sla_breach BOOLEAN`…) pour faciliter les requêtes. Hive convertit une
valeur invalide en `NULL` sans erreur : le contrôle qualité de référence est
donc celui de Spark, pas cette table.

## 3. Partitions Hive et dossiers HDFS

Les partitions sont découvertes par `MSCK REPAIR TABLE … SYNC PARTITIONS`,
rejoué par `06_repair_partitions.hql` après chaque run Spark : une nouvelle
date ou un nouveau `run_id` crée un dossier inconnu de Hive, et `SYNC`
retire aussi les partitions dont le dossier a disparu.

Preuve de correspondance, trois niveaux :

1. **Automatique** : `03_create_hive.sh` compare, pour `raw_application_logs`,
   `processed_events`, `processed_app_daily_metrics` et
   `processed_team_daily_metrics`, l'**ensemble** des partitions de
   `SHOW PARTITIONS` à l'ensemble des dossiers `clé=valeur` présents dans HDFS
   (pas seulement leur nombre : deux listes de même taille mais différentes
   sont détectées). Statut `OK` si les deux ensembles sont identiques, `EMPTY`
   si la table n'a aucune partition, `MISMATCH` sinon, avec le nombre d'écarts
   dans `comment`. Chaque contrôle ajoute une ligne à
   `audit/hive_partition_checks/check_date=<jour>/checks.csv` (table
   `audit_hive_partition_checks` : `check_ts`, `table_name`,
   `hive_partition_count`, `hdfs_dir_count`, `status`, `comment`) ; un
   `MISMATCH` fait échouer le script après écriture de la ligne. Attendu :
   90 = 90 et `OK` pour les quatre tables.
2. **Par l'emplacement** : `DESCRIBE FORMATTED processed_events
   PARTITION (event_date='2026-01-15')` affiche `Location:
   …/datalake/processed/events/event_date=2026-01-15`, à comparer avec
   `hdfs dfs -ls`.
3. **Par le plan** : `EXPLAIN DEPENDENCY` liste les partitions lues (voir
   section 5).

## 4. Requêtes livrées

| Fichier | Requête | Ce qu'elle montre | Exigence de l'énoncé |
|---|---|---|---|
| `10_analyses.hql` | Q0 | une ligne par application avec équipe, contrat SLA et budget (jointure des référentiels) | interroger les référentiels |
| | Q1a, Q1b | volume par jour : `raw_application_logs` sur janvier (31 partitions sur 90) réconcilié avec `processed_app_daily_metrics` ; puis les 90 jours depuis les indicateurs | volume d'événements par jour |
| | Q2a, Q2b | applications les plus en erreur en prod (5xx, 4xx, disponibilité, jours sous la cible) ; détail par code HTTP sur la dernière semaine (7 partitions) | applications les plus en erreur |
| | Q3a à Q3d | taux de dépassement par application face à `sla_ms` ; ampleur (`latency_bucket`) ; incidents les plus graves ; synthèse des incidents par application | dépassements de SLA |
| | Q4a, Q4b | indicateurs par équipe et environnement ; budget de run rapporté au volume (2026 seulement, budget compté une fois par équipe et par jour) | indicateurs par équipe |
| | Q5a à Q5g | runs, contrôles qualité, rejets par raison, explication de `event_before_deployment`, chemins produits, manifeste d'ingestion, contrôle des partitions | traçabilité |
| `11_partition_pruning.hql` | | même agrégation avec et sans filtre de partition, `EXPLAIN DEPENDENCY`, `EXPLAIN`, `SHOW PARTITIONS`, `DESCRIBE FORMATTED … PARTITION` | filtre par partition contre requête non filtrée |
| `12_lookup_examples.hql` | | recherche d'un `request_id` dans la seule partition déduite de l'identifiant ; recherche d'un incident | filtre efficace par date et application |

Lecture des résultats : voir [07-analyse-des-resultats.md](07-analyse-des-resultats.md).
Q2a est volontairement commentée : l'écart entre applications est de
± 0,4 point, il ne permet pas de désigner une application « plus fragile ».
Les analyses sur toute la période passent par les tables d'indicateurs
(quelques Ko par jour) ; `processed_events` et `raw_application_logs` ne sont
lues qu'avec un filtre de partition.

## 5. Preuve du *partition pruning*

```sql
-- sans filtre : toutes les partitions sont listées dans input_partitions
EXPLAIN DEPENDENCY
SELECT COUNT(*) FROM processed_events WHERE app_id = 'payment-api';

-- avec filtre de partition : une seule partition
EXPLAIN DEPENDENCY
SELECT COUNT(*) FROM processed_events
WHERE event_date = '2026-01-15' AND app_id = 'payment-api';
```

| Table | Sans filtre | Avec filtre sur un jour |
|---|---:|---:|
| `raw_application_logs` | 90 partitions | 1 partition |
| `processed_events` | 90 partitions | 1 partition |
| Durée `raw_application_logs` (Docker) | 27,6 s | 3,9 s |
| Durée `processed_events` (Docker) | 17,2 s | 1,6 s |

Le filtre `app_id` seul ne réduit pas le nombre de partitions lues : c'est la
conséquence assumée du partitionnement par date seule
([03](03-partitionnement-et-performance.md)).

## 6. Recherche par `request_id`

`request_id` encode sa date (`req-20260115-00000711` → `2026-01-15`). La
partie A de `12_lookup_examples.hql` en déduit le filtre
`event_date = '2026-01-15'` : un seul fichier lu au lieu de 90
(`EXPLAIN DEPENDENCY` à l'appui). La partie B retrouve un incident, la
partie C relit les événements d'une application sur quelques heures de la
journée de l'incident. C'est le complément de HBase pour tout ce qui n'y est
pas stocké (voir [05-hbase.md](05-hbase.md)).
