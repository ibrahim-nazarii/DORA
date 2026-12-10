# Scripts Hive (`hive/`)

Couche SQL du projet : des **tables externes** Hive 4 posées sur les zones
`raw`, `reference`, `processed` et `audit` du datalake HDFS. Hive ne possède
aucun fichier : `DROP TABLE` ne supprime jamais de données
(`external.table.purge=false`, explicite sur chaque table).

## Fichiers et ordre d'exécution

| Ordre | Fichier | Rôle | Quand |
|---|---|---|---|
| (init) | `00_settings_docker.hql` | mode local MapReduce pour les petites requêtes | Docker uniquement, passé avec `-i` |
| 1 | `01_database.hql` | base `dora08_<id>` et son emplacement | installation |
| 2 | `02_raw_tables.hql` | `raw_application_logs` (CSV, partitions `year/month/day`) | installation |
| 3 | `03_reference_tables.hql` | 6 tables `ref_*` (CSV) | installation |
| 4 | `04_processed_tables.hql` | 5 tables `processed_*` (Parquet, `event_date`) | installation |
| 5 | `05_audit_tables.hql` | 5 tables `audit_*` (Parquet par `run_id`, CSV par `load_id` / `check_date`) | installation |
| 6 | `06_repair_partitions.hql` | `MSCK REPAIR TABLE … SYNC PARTITIONS` sur les 9 tables partitionnées | **après chaque run Spark** |
| — | `10_analyses.hql` | requêtes demandées : volume/jour, erreurs, SLA et incidents, équipes et budget, audit | analyse, démo |
| — | `11_partition_pruning.hql` | requête filtrée contre non filtrée, `EXPLAIN DEPENDENCY`, `SHOW PARTITIONS`, `DESCRIBE FORMATTED … PARTITION` | démo |
| — | `12_lookup_examples.hql` | recherche par `request_id` (partition déduite de l'id), incident, retour aux preuves | démo |

Les fichiers 01 à 06 sont rejouables (`IF NOT EXISTS`, `DROP TABLE IF EXISTS`
puis `CREATE`). Les tables peuvent être créées avant le premier run Spark :
elles sont alors vides, et `06` découvre les partitions ensuite.

## Variables

Toutes les parties variables passent par `--hivevar` :

| Variable | Docker | Cluster (ex. `jean.dupont`) |
|---|---|---|
| `db` | `dora08_hadoop` | `dora08_jean_dupont` (caractères hors `[A-Za-z0-9_]` → `_`) |
| `base` | `/user/hadoop/datalake` | `/user/jean.dupont/datalake` |
| `db_location` | `/user/hadoop/hive/dora08_hadoop.db` | `/user/jean.dupont/hive/dora08_jean_dupont.db` |

`10`, `11`, `12` et `06` n'utilisent que `db`.

## Exécution

Méthode normale : les scripts du projet, qui lisent `conf/docker.env` ou
`conf/cluster.env`.

```bash
scripts/03_create_hive.sh docker     # 01 -> 06 + contrôle partitions/dossiers
scripts/05_demo.sh docker            # requêtes de démonstration
```

Exécution manuelle, **dans le conteneur** (`docker exec -it -u hadoop tp-hadoop bash -l`,
projet copié dans `/home/hadoop/projet-dora`) :

```bash
cd /home/hadoop/projet-dora
HIVE_URL='jdbc:hive2://localhost:10000/default;auth=noSasl'
U=$(whoami)
DB="dora08_$(echo "$U" | sed 's/[^A-Za-z0-9_]/_/g')"
VARS="--hivevar db=$DB --hivevar base=/user/$U/datalake --hivevar db_location=/user/$U/hive/$DB.db"

for f in hive/0[1-6]_*.hql; do
  beeline -u "$HIVE_URL" -n "$U" -i hive/00_settings_docker.hql $VARS -f "$f" || break
done
beeline -u "$HIVE_URL" -n "$U" -i hive/00_settings_docker.hql $VARS -f hive/10_analyses.hql
```

**Sur le cluster**, depuis le gateway, mêmes commandes **sans** `-i
hive/00_settings_docker.hql`, après :

```bash
source /etc/profile.d/hadoop.sh
source /etc/profile.d/hive.sh
cd ~/projet-dora
```

Après chaque run Spark (nouvelles dates, nouveau `run_id`) :

```bash
beeline -u "$HIVE_URL" -n "$U" $VARS -f hive/06_repair_partitions.hql
```

`beeline -f` s'arrête à la première erreur. Pour une requête isolée, ouvrir
`beeline -u "$HIVE_URL" -n "$U"` puis `USE dora08_<id>;`.

## Points de conception

- **Colonnes Parquet** : Hive associe les colonnes par **nom** ; les DDL de
  `04` et `05` reprennent exactement les noms et types écrits par Spark
  (contrat §3.1 à §3.7). La colonne de partition n'est que dans
  `PARTITIONED BY` (elle vient du nom du dossier).
- **Colonnes CSV** : association par **position** ; ordre identique à
  l'en-tête, en-tête ignoré (`skip.header.line.count`).
- **Valeurs de partition** : toujours des chaînes (`month='01'`, pas `1`).
- **Mots-clés** : aucune colonne n'est un mot réservé de Hive 4.0.1 (vérifié
  sur la grammaire). `year`, `month`, `day`, `status`, `comment`, `location`,
  `dependency` sont des mots-clés non réservés : backticks dans les DDL par
  prudence. `_corrupt_record` doit être entre backticks (un identifiant Hive
  commence par une lettre ou un chiffre).
- **Statistiques** : les fichiers sont écrits hors de Hive ;
  `10`/`11`/`12` désactivent les réponses tirées des statistiques
  (`hive.compute.query.using.stats=false`) pour toujours lire les fichiers.

## Dépannage

| Symptôme | Cause probable | Action |
|---|---|---|
| Table vide après un run Spark | partitions inconnues du métastore | rejouer `06_repair_partitions.hql` |
| `MSCK` échoue sur un nom de dossier | dossier qui n'est pas `clé=valeur` sous la table | le retirer de HDFS (les fichiers `_SUCCESS` et `.xxx` sont ignorés) |
| Erreur de conversion Parquet (`INT`/`BIGINT`) | schéma Spark modifié sans mettre à jour `04`/`05` | aligner la DDL puis rejouer le fichier |
| Heures `TIMESTAMP` décalées | HiveServer2 hors fuseau UTC (Spark écrit en UTC) | se fier à `event_date` / `event_hour`, qui sont du texte |
| Erreur sur une colonne `ARRAY`/`MAP` en lecture vectorisée | limite du lecteur Parquet vectorisé | `SET hive.vectorized.execution.enabled=false;` pour la session |
