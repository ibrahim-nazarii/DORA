# 06 — Audit et traçabilité

Décision liée : [D13](00-decisions.md#d13--audit-et-traçabilité).

Objectif : pouvoir répondre après coup, sans relancer quoi que ce soit, à
« quels fichiers ont été traités, par quel run, avec quels paramètres, avec
quel résultat, et où sont les sorties ? ».

## 1. Chaîne de traçabilité

```text
livraison datalake/
   │  01_load_hdfs.sh
   ▼
audit/ingestion_manifest/load_id=…      taille, lignes, SHA-256, checksum HDFS, auteur, date
   │  02_run_spark.sh
   ▼
audit/runs/run_id=…  (+ runs_json)      paramètres, ID YARN, fichiers lus, compteurs, chemins produits
audit/quality_checks/run_id=…           une ligne par règle
audit/rejects/run_id=…                  lignes rejetées et raisons
   │
   ▼
processed/*  (colonne run_id)           chaque ligne connaît le run qui l'a écrite
   │  03_create_hive.sh
   ▼
audit/hive_partition_checks/check_date=…   partitions Hive = dossiers HDFS
   │  04_load_hbase.sh
   ▼
HBase  (detected_run_id, *_path)         chaque ligne pointe vers sa partition HDFS
```

## 2. Artefacts d'audit

| Artefact | Producteur | Contenu | Table Hive |
|---|---|---|---|
| `audit/ingestion_manifest/load_id=load_<AAAAMMJJTHHMMSSZ>/manifest.csv` | `01_load_hdfs.sh` | une ligne par fichier chargé : `hdfs_path`, `size_bytes`, `line_count`, `sha256`, `hdfs_checksum`, `loaded_at`, `loaded_by` | `audit_ingestion_manifest` |
| `audit/runs/run_id=run_<AAAAMMJJTHHMMSSZ>/` | job Spark | résumé du run, une ligne (Parquet) | `audit_runs` |
| `audit/runs_json/run_id=…/` | job Spark | même résumé en JSON lisible | — |
| `audit/quality_checks/run_id=…/` | job Spark | une ligne par règle REJECT, FLAG, CHECK | `audit_quality_checks` |
| `audit/rejects/run_id=…/` | job Spark | lignes rejetées, valeurs d'origine, raisons | `audit_rejects` |
| `audit/hive_partition_checks/check_date=…/checks.csv` | `03_create_hive.sh` | partitions Hive contre dossiers HDFS par table | `audit_hive_partition_checks` |

Les dossiers `run_id=` et `load_id=` ne sont jamais réécrits : chaque run
ajoute sa trace, l'historique est complet.

## 3. Manifeste d'ingestion

Le manifeste prouve que le fichier présent dans HDFS est le fichier livré :
le SHA-256 est calculé sur le fichier local, `hdfs dfs -checksum` sur la copie
HDFS, et `line_count` doit valoir 10 001 (10 000 lignes + en-tête) pour
chaque fichier de logs fourni. Un fichier déjà présent n'est pas rechargé ;
le script le signale. Vérification ultérieure d'un fichier :

```bash
hdfs dfs -checksum $BASE/raw/application_logs/year=2026/month=01/day=15/application_logs.csv
```

## 4. Résumé de run

| Groupe | Champs |
|---|---|
| Identité | `run_id`, `status` (`SUCCESS`, `FAILED`, `FAILED_QUALITY`), `error_message` |
| Exécution | `yarn_application_id`, `spark_version`, `master`, `deploy_mode`, `spark_user` |
| Paramètres | `base_path`, `start_date`, `end_date`, `parameters` (JSON de tous les arguments) |
| Durée | `started_at`, `ended_at`, `duration_seconds` |
| Entrées | `input_partition_count`, `input_files` (liste), `input_rows` |
| Résultats | `valid_rows`, `rejected_rows`, `flagged_rows`, `reject_counts` et `flag_counts` (par règle), `incident_count` |
| Sorties | `output_paths` (nom → chemin HDFS) |

Le même résumé est affiché en français sur la sortie standard du driver.

Codes de sortie :

| Statut | Sorties `processed` | Code retour |
|---|---|---|
| `SUCCESS` | écrites | 0 |
| `FAILED_QUALITY` (rejets > `--max-reject-ratio`) | non modifiées ; rejets et audit écrits | 2 |
| `FAILED` (exception, dérive de schéma…) | incomplètes possibles ; résumé écrit au mieux avec `error_message` | 1 |

En mode `cluster` (cluster du cours), le driver tourne dans YARN :
`spark-submit` renvoie un code d'échec générique et le résumé console est dans
les logs YARN. Le statut exact se lit dans `audit_runs`.

## 5. Liens vers YARN

`yarn_application_id` relie le run à ses traces d'exécution :

```bash
yarn application -status <yarn_application_id>
yarn logs -applicationId <yarn_application_id> | less
```

| Interface | Docker | Cluster |
|---|---|---|
| YARN ResourceManager | http://localhost:8088 | http://<gateway_public_ip>:8088 |
| Spark History Server | http://localhost:18080 | http://<gateway_public_ip>:18080 |

Les logs YARN finissent par être purgés ; l'audit dans HDFS reste.

## 6. Questions types et requêtes

```sql
-- Derniers runs et leur résultat
SELECT run_id, status, start_date, end_date, input_rows, valid_rows,
       rejected_rows, flagged_rows, incident_count, duration_seconds
FROM audit_runs ORDER BY run_id DESC LIMIT 5;

-- Quel run a produit les données du 15 janvier ?
SELECT DISTINCT run_id FROM processed_events WHERE event_date = '2026-01-15';

-- Contrôles qualité non OK d'un run
SELECT rule_id, rule_type, affected_rows, total_rows, ratio, status
FROM audit_quality_checks
WHERE run_id = '<run_id>' AND status <> 'OK';

-- Le chargement est-il complet ?
SELECT load_id, COUNT(*) AS fichiers, SUM(size_bytes) AS octets
FROM audit_ingestion_manifest GROUP BY load_id;
```

Ces requêtes sont reprises dans la section Q5 de `hive/10_analyses.hql`.

## 7. Rejeu et idempotence

| Action | Effet sur la traçabilité |
|---|---|
| Relancer `01_load_hdfs.sh` | fichiers existants ignorés et signalés ; nouveau manifeste pour les seuls fichiers chargés |
| Relancer le job sur une plage de dates | nouveau `run_id` ; seules les dates de la plage sont réécrites et portent ce `run_id` ; incidents et exports HBase recalculés sur tout l'historique |
| Relancer `03_create_hive.sh` | tables recréées, partitions réparées, nouveau contrôle de partitions |
| Relancer `04_load_hbase.sh` | tables HBase recréées depuis les derniers exports |

Après un retraitement partiel, `processed_events` peut donc contenir plusieurs
`run_id` (un par date) : c'est voulu, chaque partition indique le run qui l'a
produite.
