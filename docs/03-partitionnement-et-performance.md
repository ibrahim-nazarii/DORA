# 03 — Partitionnement et performance

Décisions liées : [D6](00-decisions.md#d6--partitionnement-par-event_date-seul-un-fichier-par-date),
[D7](00-decisions.md#d7--format-de-sortie--parquet-snappy),
[D8](00-decisions.md#d8--choix-de-performance-spark).

## 1. Volumétrie de départ

| Élément | Valeur mesurée |
|---|---|
| Fichiers bruts | 90 (un par jour, du 2025-12-01 au 2026-02-28) |
| Lignes par fichier | 10 000 exactement (+ en-tête) |
| Taille par fichier / totale | ≈ 3,3 Mo / 293 Mo (CSV) |
| Colonnes | 30 |
| Référentiels | 6 tables, 6 à 48 lignes |
| Bloc HDFS | 128 Mo (un fichier brut occupe un seul bloc) |

## 2. Partitionnement retenu

| Dataset | Partition | Fichiers attendus | Raison |
|---|---|---|---|
| `raw/application_logs` | `year/month/day` (fourni) | 90 | organisation d'origine conservée |
| `processed/events` | `event_date` | 90 (1 par date) | filtre principal de toutes les analyses |
| `processed/app_daily_metrics` | `event_date` | 90 | retraitement idempotent d'une date |
| `processed/team_daily_metrics` | `event_date` | 90 | idem |
| `processed/incidents` | aucune | 1 | ≈ 150 à 200 lignes, recalculé sur tout l'historique |
| `processed/deployment_metrics` | aucune | 1 | 48 lignes |
| `processed/hbase_export/*` | aucune | 1 par table | entrée d'`ImportTsv` |

Alternatives comparées pour `processed/events` :

| Option | Partitions | Lignes par fichier | Verdict |
|---|---:|---:|---|
| `event_date` | 90 | 10 000 | **retenue** |
| `event_date` + `app_id` | 1 080 | ≈ 830 | trop de petits fichiers |
| `event_date` + `app_id` + `environment` | 2 160 | ≈ 420 | idem, aggravé |
| mois (`year_month`) | 3 | ≈ 300 000 | fichiers plus gros, mais un filtre sur un jour lit un mois entier et un retraitement d'un jour réécrit le mois |

Le filtre par application ou par équipe, demandé « lorsque pertinent »,
s'applique **à l'intérieur** du fichier du jour : il est petit, et Parquet ne
lit que les colonnes utiles. Sur le cluster (50 000 événements par jour selon
l'énoncé), les fichiers sont cinq fois plus gros et le choix reste valable.

Format de la valeur : `event_date` est un `STRING` `AAAA-MM-JJ`. L'ordre
alphabétique est l'ordre chronologique, donc `BETWEEN '2026-01-01' AND
'2026-01-31'` fonctionne et reste un filtre de partition dans Spark comme dans
Hive.

## 3. Nombre de fichiers et partitions Spark

- **Un fichier par date** :
  `df.repartition("event_date").write.partitionBy("event_date")`. Le
  `repartition` envoie toutes les lignes d'une date dans la même tâche. Sans
  lui, après le shuffle du contrôle de doublons, les lignes d'une date sont
  réparties entre les 8 partitions et chaque tâche écrirait son propre
  fichier dans chaque dossier de date (jusqu'à 8 × 90 = 720 fichiers).
- **`spark.sql.shuffle.partitions = 8`** (option `--shuffle-partitions`), avec
  AQE activé pour fusionner les partitions trop petites. La valeur par défaut
  (200) créerait 200 tâches pour agréger quelques milliers de lignes.
- **Écrasement dynamique** (`partitionOverwriteMode = dynamic`) : un run sur
  `--start-date 2026-01-15 --end-date 2026-01-15` ne remplace que
  `event_date=2026-01-15` ; les 89 autres dossiers ne sont pas touchés.
- **Un fichier** pour les petites tables (`coalesce(1)`), sans coût notable.

Nombre de fichiers de données attendu dans `processed` après un run complet :
90 × 3 + 2 + 4 = **276** (hors marqueurs `_SUCCESS`). Taille totale de
`processed` mesurée : 108 Mo (`events` 80 Mo, exports HBase 25 Mo,
indicateurs 2,8 Mo).

## 4. Mémoire et jointures

- **Broadcast** explicite des 6 référentiels (48 lignes au plus) : aucune
  redistribution des 900 000 événements pour les jointures. Ils sont d'abord
  regroupés en trois tables de correspondance (application + SLA + équipe,
  service, déploiement), dédoublonnées sur leur clé pour qu'une jointure ne
  puisse pas multiplier les lignes ; le budget est diffusé lors de l'agrégat
  par équipe.
- **Persistance** `MEMORY_AND_DISK` du DataFrame validé : il alimente les
  statistiques qualité, les rejets, les contrôles et l'écriture des
  événements ; sans cache, chaque action relirait et reparserait les 293 Mo
  de CSV. Dans Docker, l'exécuteur a 512 Mo de tas, soit environ 127 Mo de
  mémoire unifiée Spark ((512 − 300) × 0,6) : les données débordent sur
  disque, d'où `MEMORY_AND_DISK`. Le cache est libéré dès les événements
  écrits ; les agrégats relisent ensuite `processed/events` en Parquet, ce
  qui ne lit que les colonnes utiles. Les fenêtres signalées, réutilisées par
  les incidents, l'agrégat par équipe et `app_status`, sont aussi persistées.
- **Ressources Docker** : NodeManager de 2 048 Mo et 2 vcores. L'AM YARN
  (512 + 384 Mo) et un exécuteur (512 + 384 Mo) occupent 1 792 Mo ; un second
  exécuteur ne tiendrait pas. Sur le cluster : 2 exécuteurs de 1 Go dans la
  file `students`, allocation dynamique désactivée pour rester prévisible sur
  une ressource partagée.

## 5. Filtres et *partition pruning*

### Dans Spark

Les dates `--start-date` / `--end-date` filtrent sur les colonnes de
partition `year`, `month`, `day` de `raw`. Le filtre apparaît dans le plan
physique sous `PartitionFilters` et Spark ne liste que les dossiers retenus :
un run d'un jour lit 1 fichier sur 90. Sans dates, toutes les partitions sont
lues.

Ces comportements sont vérifiés par les tests de `spark/tests/` :
`test_raw_read_prunes_partitions` (filtre présent dans `PartitionFilters`),
`test_one_parquet_file_per_event_date` (un fichier par date) et
`test_incremental_rerun_replaces_only_its_date` (un retraitement ne réécrit
que sa date).

### Dans Hive

`hive/11_partition_pruning.hql` exécute la même agrégation avec et sans
filtre de partition, sur `raw_application_logs` et sur `processed_events`,
précédée de `EXPLAIN DEPENDENCY`, qui liste les partitions réellement lues
(`input_partitions`) :

| Requête | Partitions lues attendues |
|---|---|
| `raw_application_logs` sans filtre | 90 |
| `raw_application_logs` avec `year='2026' AND month='01' AND day='15'` | 1 |
| `processed_events` sans filtre | 90 |
| `processed_events` avec `event_date = '2026-01-15'` | 1 |

Durées Hive mesurées sur Docker (même agrégation, avec et sans filtre de
partition) : `raw_application_logs` 3,9 s contre 27,6 s (× 7),
`processed_events` 1,6 s contre 17,2 s (× 11). Détail dans
[04-hive.md](04-hive.md).

## 6. Format colonne

Parquet compressé Snappy pour toutes les sorties analytiques : lecture des
seules colonnes utiles, statistiques par colonne, lecture native par Spark et
Hive. ORC est écarté car Hive 4, dans l'image Docker du cours, peut échouer à
lire l'ORC écrit par Spark (incompatibilité ORC/protobuf signalée au TP 06).

| Mesure | Valeur |
|---|---|
| `raw` (CSV) | 293 Mo |
| `processed/events` (Parquet) | 80 Mo (90 fichiers d'environ 900 Ko) |
| Taux de compression | ÷ 3,7, avec 57 colonnes au lieu de 30 |
| Durée d'un run complet | 40 s en Spark local (4 cœurs) ; 212 s sur Docker/YARN (1 exécuteur, 1 cœur) |
| Durée d'un run d'un jour | 12 s en Spark local ; 34 s sur Docker/YARN |

Commande de mesure : `hdfs dfs -du -s -h $BASE/raw $BASE/processed/*`.
