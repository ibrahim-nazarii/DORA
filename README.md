# Projet DORA — Industrialisation du fil rouge (TP 08)

Chaîne Big Data complète sur les logs applicatifs du fil rouge DORA :
chargement dans un data lake HDFS, contrôle, typage et enrichissement avec
Spark, exposition analytique dans Hive, accès rapides dans HBase, audit de
chaque exécution. Le même code tourne dans le conteneur Docker du TP 01 et
sur le cluster du cours.

| Élément | Valeur |
|---|---|
| Données | 900 000 événements, 90 jours (2025-12-01 → 2026-02-28), 12 applications, 6 référentiels |
| Traitement | 1 job Spark (`spark/jobs/dora_pipeline_job.py`), sorties Parquet partitionnées par `event_date` |
| Hive | base `dora08_<id>`, 17 tables externes (raw, référentiels, résultats, audit) |
| HBase | namespace `dora08_<id>`, 4 tables, ≈ 87 000 lignes (moins de 10 % des événements) |
| Exécution | `scripts/run_all.sh docker` ou `scripts/run_all.sh cluster` |

## Arborescence

```text
projet-dora/
├── README.md
├── conf/                     docker.env, cluster.env (chemins, utilisateur, options spark-submit)
├── scripts/                  lib.sh, 00 à 05, run_all.sh, local_test.sh
├── spark/
│   ├── jobs/dora_pipeline_job.py        point d'entrée (spark-submit)
│   ├── src/dora_pipeline/               config, schemas, io, quality, transforms,
│   │                                    metrics, incidents, hbase_export, audit
│   ├── tests/                           tests pytest sur un mini data lake synthétique
│   └── requirements-dev.txt
├── hive/                     00_settings_docker.hql, 01 à 06 (création), 10 à 12 (requêtes), README.md
├── hbase/                    01_create_tables.rb, 02_demo_lookups.rb
└── docs/                     dossier de justification (voir plus bas)
```

## Prérequis

| Environnement | Prérequis |
|---|---|
| Docker | image et conteneur `tp-hadoop` du TP 01 démarrés (`docker compose up -d` dans `tp/01-big-data-hadoop`) ; répertoire `datalake/` fourni sur l'hôte |
| Cluster | compte `nom.prenom` avec clé SSH (TP 01) ; accès à la file YARN `students` ; répertoire `datalake/` copié sur le gateway |
| Tests locaux (facultatif) | Python 3.8+, Java 17, `pip install -r spark/requirements-dev.txt` (pyspark 3.5.8, pytest) |

Le code Python n'utilise que PySpark et la bibliothèque standard.

## Démarrage rapide — Docker

Le dépôt n'est pas monté dans le conteneur : il est copié avec `docker cp`.

```bash
# Sur l'hôte, depuis le dossier projet-dora
scripts/00_copy_to_docker.sh docker
#   copie le projet dans /home/hadoop/projet-dora et le datalake dans /home/hadoop/datalake ;
#   datalake lu par défaut dans ../big-data/tp/08-dora-industrialisation/datalake,
#   sinon : scripts/00_copy_to_docker.sh docker /chemin/vers/datalake

# Dans le conteneur
docker exec -it --user hadoop tp-hadoop bash
cd ~/projet-dora
scripts/run_all.sh docker
```

Validé sur l'image Docker du cours le 10/12/2026 : chaîne complète en
5 min 25 s (Spark 3 min 20 s sur un seul exécuteur de 512 Mo), relançable sans
effet de bord (l'étape 01 ignore les fichiers déjà présents dans `raw`).
Ensuite : `scripts/05_demo.sh docker --quick` (9 s) pour la démonstration.

## Démarrage — cluster du cours

```bash
# Sur le poste (adapter le chemin du datalake fourni)
scp -i ~/.ssh/m2-hadoop-student -r projet-dora nom.prenom@<gateway_public_ip>:~/
scp -i ~/.ssh/m2-hadoop-student -r big-data/tp/08-dora-industrialisation/datalake nom.prenom@<gateway_public_ip>:~/

# Sur le gateway
ssh -i ~/.ssh/m2-hadoop-student nom.prenom@<gateway_public_ip>
cd ~/projet-dora
scripts/run_all.sh cluster
```

Les scripts chargent eux-mêmes `/etc/profile.d/{hadoop,spark,hive,hbase}.sh`.
Si le datalake est ailleurs que dans `~/datalake` (jeu de données propre au
cluster par exemple) : `DATALAKE_LOCAL=/chemin/vers/datalake scripts/run_all.sh cluster`.

Sur le cluster, l'identifiant est assaini pour Hive et HBase (`.` et `-`
deviennent `_`) : `dupont.jean` donne la base `dora08_dupont_jean`. Le job
Spark tourne en mode `cluster` dans la file `students` : le driver est dans
YARN, son affichage se lit avec `yarn logs -applicationId <id>` ; dans les
deux modes, `02_run_spark.sh` affiche à la fin le résumé JSON du run
(`audit/runs_json`).

## Étapes une à une

Tous les scripts prennent l'environnement en premier argument et sont
rejouables.

| Script | Rôle |
|---|---|
| `scripts/00_copy_to_docker.sh docker [chemin_du_datalake]` | (hôte) copie du projet et du data lake dans le conteneur ; le data lake n'est recopié que s'il a changé |
| `scripts/01_load_hdfs.sh docker\|cluster` | création des zones, chargement de `raw` et `reference` sans écrasement, manifeste d'ingestion, passage en lecture seule |
| `scripts/02_run_spark.sh docker\|cluster [options du job]` | construction de l'archive Python et `spark-submit` du pipeline |
| `scripts/03_create_hive.sh docker\|cluster` | base, tables externes, `MSCK REPAIR`, contrôle partitions Hive / dossiers HDFS |
| `scripts/04_load_hbase.sh docker\|cluster` | création des tables HBase, 4 chargements `ImportTsv`, comptages |
| `scripts/05_demo.sh docker\|cluster [--quick] [--pruning]` | requêtes Hive (`10_analyses.hql` complet, ou deux requêtes rapides avec `--quick` ; `11_partition_pruning.hql` avec `--pruning`) puis recherches HBase (`hbase/02_demo_lookups.rb`) |
| `scripts/run_all.sh docker\|cluster [options du job]` | 01 → 02 → 03 → 04, durée de chaque étape, arrêt à la première erreur ; options transmises au job Spark |

Options du job Spark (transmises par `02_run_spark.sh` et `run_all.sh`) :

| Option | Défaut | Rôle |
|---|---|---|
| `--base-path` | fourni par le script | racine du data lake (`/user/<id>/datalake`) |
| `--start-date`, `--end-date` | toutes les partitions | plage de dates incluse, filtrée sur les partitions |
| `--run-id` | `run_<AAAAMMJJTHHMMSSZ>` (UTC) | identifiant du run |
| `--shuffle-partitions` | 8 | partitions de shuffle |
| `--incident-min-events` | 10 | événements minimum par fenêtre horaire |
| `--incident-error-rate` | 0.25 | seuil de taux de 5xx |
| `--incident-breach-rate` | 0.60 | seuil de taux de dépassement SLA |
| `--recent-days` | 7 | profondeur des tables HBase « récentes » |
| `--max-reject-ratio` | 0.05 | au-delà : statut `FAILED_QUALITY`, code retour 2 |

Exemple : retraiter une seule journée.

```bash
scripts/02_run_spark.sh docker --start-date 2026-01-15 --end-date 2026-01-15
scripts/03_create_hive.sh docker && scripts/04_load_hbase.sh docker
```

## Où trouver les résultats

| Quoi | Où |
|---|---|
| Données brutes et référentiels | `/user/<id>/datalake/raw`, `/user/<id>/datalake/reference` |
| Résultats Spark (Parquet) | `/user/<id>/datalake/processed/{events,app_daily_metrics,team_daily_metrics,incidents,deployment_metrics}` |
| Exports pour HBase (TSV) | `/user/<id>/datalake/processed/hbase_export/` |
| Audit | `/user/<id>/datalake/audit/{ingestion_manifest,rejects,quality_checks,runs,runs_json,hive_partition_checks}` |
| Tables Hive | base `dora08_<id>` : `raw_application_logs`, `ref_*`, `processed_*`, `audit_*` |
| Requêtes Hive | `hive/10_analyses.hql`, `hive/11_partition_pruning.hql`, `hive/12_lookup_examples.hql` |
| Tables HBase | `dora08_<id>:incidents`, `:app_status`, `:error_requests`, `:sla_breaches_recent` ; exemples dans `hbase/02_demo_lookups.rb` |
| Interfaces (Docker) | YARN http://localhost:8088, NameNode http://localhost:9870, Spark History http://localhost:18080, HBase http://localhost:16010 |

## Tests locaux

```bash
scripts/local_test.sh [chemin_du_datalake] [options du job Spark]
```

Sur le poste de développement, sans Hadoop. Lance les tests pytest puis un
run complet `--master local[4]` sur une copie temporaire du data lake (le
répertoire fourni n'est jamais modifié) et vérifie un fichier par partition.
Durée : environ 75 s (80 tests en 30 s, puis le pipeline complet en 40 s).

Avec PySpark installé par `pip` dans un environnement virtuel, indiquer
l'interpréteur et le Spark de cet environnement :

```bash
python3 -m venv .venv && .venv/bin/pip install -r spark/requirements-dev.txt
PYTHON=.venv/bin/python SPARK_SUBMIT=.venv/bin/spark-submit \
SPARK_HOME="$(.venv/bin/python -c 'import pyspark, os; print(os.path.dirname(pyspark.__file__))')" \
scripts/local_test.sh
```

`KEEP_TMP=1` conserve la copie et les résultats pour les inspecter.

## Documentation

| Document | Contenu |
|---|---|
| [00-decisions.md](docs/00-decisions.md) | les 14 décisions : alternatives, justification, conséquences |
| [01-architecture.md](docs/01-architecture.md) | flux, zones HDFS, rôle des composants, Docker et cluster |
| [02-schemas-et-qualite.md](docs/02-schemas-et-qualite.md) | schéma typé, champs obligatoires, règles de rejet et de signalement |
| [03-partitionnement-et-performance.md](docs/03-partitionnement-et-performance.md) | partitionnement, nombre de fichiers, mémoire, *pruning* |
| [04-hive.md](docs/04-hive.md) | tables, partitions et dossiers, requêtes livrées |
| [05-hbase.md](docs/05-hbase.md) | cas d'accès, RowKey, familles, liens HDFS, limites |
| [06-audit-et-tracabilite.md](docs/06-audit-et-tracabilite.md) | manifeste, résumé de run, contrôles, liens YARN |
| [07-analyse-des-resultats.md](docs/07-analyse-des-resultats.md) | indicateurs observés et interprétation |
| [08-limites-et-evolutions.md](docs/08-limites-et-evolutions.md) | limites et évolutions |
| [09-demo-10-minutes.md](docs/09-demo-10-minutes.md) | script de démonstration et plan B |
| [10-organisation-equipe.md](docs/10-organisation-equipe.md) | répartition, jalons, relectures |

## Critères d'évaluation : où ils sont traités

| Critère | Où c'est traité |
|---|---|
| Modélisation | zones HDFS : [01](docs/01-architecture.md), [D1](docs/00-decisions.md#d1--zones-hdfs-et-immutabilité-de-raw) ; schémas : [02](docs/02-schemas-et-qualite.md) ; tables Hive : [04](docs/04-hive.md) ; tables HBase : [05](docs/05-hbase.md) |
| Spark | code `spark/src/dora_pipeline/` et tests `spark/tests/` ; typage et règles : [02](docs/02-schemas-et-qualite.md) ; jointures : [D5](docs/00-decisions.md#d5--enrichissement-par-les-référentiels) ; agrégats et incidents : [D10](docs/00-decisions.md#d10--définition-dun-incident) ; gestion des erreurs : [06 §4](docs/06-audit-et-tracabilite.md#4-résumé-de-run) |
| Performance | [03](docs/03-partitionnement-et-performance.md), [D6 à D8](docs/00-decisions.md#d6--partitionnement-par-event_date-seul-un-fichier-par-date) |
| Hive | `hive/*.hql` ; tables externes, réparation et contrôle des partitions, requêtes : [04](docs/04-hive.md) |
| HBase | `hbase/*.rb` ; RowKey, familles, volumétrie : [05](docs/05-hbase.md) |
| Traçabilité | [06](docs/06-audit-et-tracabilite.md) ; rejets : [02 §6](docs/02-schemas-et-qualite.md#6-stockage-des-rejets) |
| Démonstration | [09](docs/09-demo-10-minutes.md), `scripts/05_demo.sh` |
| Autonomie | [00](docs/00-decisions.md) (chaque choix relié à un fait mesuré), [07](docs/07-analyse-des-resultats.md), [08](docs/08-limites-et-evolutions.md), [10 §5](docs/10-organisation-equipe.md#5-préparer-la-soutenance) |

## Équipe

| Rôle | Périmètre | Nom |
|---|---|---|
| P1 | ingestion, qualité, audit Spark | à compléter |
| P2 | indicateurs, incidents, Hive | à compléter |
| P3 | HBase, scripts, démonstration | à compléter |
