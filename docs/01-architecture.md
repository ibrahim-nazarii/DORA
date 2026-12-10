# 01 — Architecture

## Vue d'ensemble

```mermaid
flowchart LR
    subgraph SRC["datalake/ fourni (CSV)"]
        L["raw/application_logs<br/>90 jours, 900 000 lignes"]
        R["reference/<br/>6 référentiels"]
    end

    subgraph HDFS["HDFS : /user/&lt;id&gt;/datalake"]
        RAW["raw/ (lecture seule)"]
        REF["reference/ (lecture seule)"]
        PROC["processed/<br/>Parquet par event_date"]
        EXP["processed/hbase_export/<br/>TSV"]
        AUD["audit/<br/>manifeste, rejets,<br/>contrôles, runs"]
    end

    SPARK["Spark sur YARN<br/>dora_pipeline_job.py"]
    HIVE["Hive<br/>base dora08_&lt;id&gt;<br/>17 tables externes"]
    HBASE["HBase<br/>namespace dora08_&lt;id&gt;<br/>4 tables"]

    L -- "01_load_hdfs.sh<br/>+ manifeste SHA-256" --> RAW
    R -- "01_load_hdfs.sh" --> REF
    RAW --> SPARK
    REF --> SPARK
    SPARK -- "02_run_spark.sh" --> PROC
    SPARK --> EXP
    SPARK --> AUD
    RAW -. "tables externes" .-> HIVE
    REF -.-> HIVE
    PROC -.-> HIVE
    AUD -. "03_create_hive.sh" .-> HIVE
    EXP -- "04_load_hbase.sh<br/>ImportTsv" --> HBASE
    HBASE -. "chemins de partition<br/>(evidence_path)" .-> PROC
```

Principe : **HDFS est la seule source de vérité**. Spark est le seul composant
qui écrit dans `processed` ; Hive ne fait que lire (tables externes) ; HBase
ne contient qu'un index de consultation rapide qui renvoie vers les partitions
HDFS.

## Zones HDFS

```text
/user/<id>/datalake                                  (B)
├── raw/application_logs/year=YYYY/month=MM/day=DD/application_logs.csv   fourni, jamais réécrit
├── reference/<nom>/<nom>.csv                        6 référentiels fournis, jamais réécrits
├── processed/                                       écrit par Spark uniquement
│   ├── events/event_date=YYYY-MM-DD/                événements valides enrichis, 1 fichier/date
│   ├── app_daily_metrics/event_date=YYYY-MM-DD/     KPI application × environnement × jour
│   ├── team_daily_metrics/event_date=YYYY-MM-DD/    KPI équipe × environnement × jour + budget
│   ├── incidents/                                   incidents détectés (1 fichier)
│   ├── deployment_metrics/                          KPI par déploiement (1 fichier)
│   └── hbase_export/{incidents,app_status,error_requests,sla_breaches_recent}/   TSV pour ImportTsv
└── audit/
    ├── ingestion_manifest/load_id=load_…/manifest.csv     un manifeste par chargement
    ├── rejects/run_id=run_…/                              lignes rejetées (si > 0)
    ├── quality_checks/run_id=run_…/                       une ligne par règle
    ├── runs/run_id=run_…/                                 résumé du run (Parquet)
    ├── runs_json/run_id=run_…/                            même résumé (JSON lisible)
    └── hive_partition_checks/check_date=YYYY-MM-DD/checks.csv
```

| Zone | Écrite par | Mode d'écriture | Lue par |
|---|---|---|---|
| `raw`, `reference` | `01_load_hdfs.sh` | ajout sans écrasement, puis `chmod -R a-w` | Spark, Hive |
| `processed` (partitionné) | Spark | écrasement dynamique : seules les dates traitées sont remplacées | Hive, Spark (incidents) |
| `processed` (non partitionné) | Spark | écrasement complet, recalcul sur tout l'historique | Hive, HBase |
| `audit/*/run_id=` | Spark | un nouveau dossier par run, jamais réécrit | Hive |
| `audit/ingestion_manifest`, `audit/hive_partition_checks` | scripts shell | un nouveau dossier par chargement ou par jour | Hive |

## Rôle de chaque composant

| Composant | Rôle dans le projet | Pourquoi lui |
|---|---|---|
| HDFS | stockage des quatre zones | exigé par l'énoncé ; données conservées et rejouables |
| YARN | exécution de Spark, des requêtes Hive (MapReduce) et d'`ImportTsv` | gestionnaire de ressources commun ; file `students` sur le cluster |
| Spark | contrôle, typage, enrichissement, KPI, incidents, exports HBase, audit | traitement distribué de 900 000 lignes en un seul passage |
| Hive | SQL sur `raw`, référentiels, résultats et audit | tables externes, preuves de *partition pruning* |
| HBase | accès par clé en quelques millisecondes | recherches ciblées que Hive fait en dizaines de secondes |

## Le job Spark

Un seul point d'entrée, `spark/jobs/dora_pipeline_job.py`, et un paquet
`spark/src/dora_pipeline/` découpé comme le projet exemple du TP 05.

```text
contrôle d'en-tête (échec immédiat si dérive de schéma)
        │
        ▼
lecture CSV (schéma STRING, filtre de dates sur les partitions)
        │
        ▼
typage ─► enrichissement : broadcast des référentiels (transforms.py)
        │
        ▼
règles REJECT / FLAG (quality.py)          DataFrame persisté MEMORY_AND_DISK
        │
        ├─► audit/rejects, audit/quality_checks
        │
        ▼ taux de rejet ≤ seuil ? sinon FAILED_QUALITY, arrêt (code 2)
processed/events                            1 fichier par date, dates du run seulement
        │
        ▼ relecture de processed/events (Parquet)
        ├─► incidents (incidents.py)                    tout l'historique
        ├─► app_daily_metrics, team_daily_metrics       dates du run seulement
        ├─► deployment_metrics (metrics.py)             tout l'historique
        └─► processed/hbase_export/* (hbase_export.py)  tout l'historique
        │
        ▼
résumé de run Parquet + JSON + affichage console (audit.py)
```

| Module | Responsabilité |
|---|---|
| `config.py` | paramètres du run et chemins dérivés de `--base-path` |
| `schemas.py` | schéma brut (30 colonnes texte), schémas typés des référentiels, en-tête attendu |
| `io.py` | lectures (logs filtrés par dates, référentiels), écritures Parquet et TSV |
| `quality.py` | typage, raisons de rejet, indicateurs `dq_flags`, contrôles qualité, empreinte des journées |
| `transforms.py` | jointures et colonnes dérivées |
| `metrics.py` | agrégats par application, équipe, déploiement |
| `incidents.py` | fenêtres horaires, seuils, fusion en incidents |
| `hbase_export.py` | 4 exports TSV au format attendu par `ImportTsv` |
| `audit.py` | `run_id`, résumé de run, gestion de l'échec |

Les agrégats sont calculés en relisant `processed/events` : la lecture
Parquet est colonne et bon marché, et elle donne accès à tout l'historique.
Les agrégats quotidiens ne portent que sur les dates du run (écrasement
dynamique). Les incidents, les métriques de déploiement et les exports HBase
sont recalculés sur **tout** l'historique : un incident peut traverser minuit,
et un retraitement partiel doit donner le même résultat qu'un run complet.

## Enchaînement des scripts

```text
hôte                       conteneur tp-hadoop ou gateway du cluster
────                       ─────────────────────────────────────────
00_copy_to_docker.sh  ──►  01_load_hdfs.sh   raw + reference + manifeste
(Docker uniquement)        02_run_spark.sh   spark-submit du pipeline
                           03_create_hive.sh base, tables, MSCK REPAIR, contrôle partitions
                           04_load_hbase.sh  création des tables, 4 ImportTsv, comptages
                           05_demo.sh        requêtes et recherches de démonstration
                           run_all.sh        01 → 02 → 03 → 04, arrêt à la première erreur
```

Les étapes sont séquentielles car elles partagent les mêmes ressources YARN :
dans Docker, l'ApplicationMaster et l'unique exécuteur Spark occupent déjà
environ 1 800 Mo sur les 2 048 Mo du NodeManager.

## Deux environnements, un seul code

| Paramètre | Docker (`conf/docker.env`) | Cluster (`conf/cluster.env`) |
|---|---|---|
| Utilisateur HDFS | `hadoop` | `nom.prenom` (`whoami`) |
| Base `B` | `/user/hadoop/datalake` | `/user/<nom.prenom>/datalake` |
| Base Hive / namespace HBase | `dora08_hadoop` | `dora08_<nom_prenom>` (identifiant assaini) |
| Mode Spark | `yarn`, `client`, 1 exécuteur de 512 Mo | `yarn`, `cluster`, file `students`, 2 exécuteurs de 1 Go |
| Initialisation Hive | `hive/00_settings_docker.hql` (mode local automatique) | aucune |
| Résumé console du run | dans le terminal | dans les logs YARN du driver (`yarn logs`) ; le résumé JSON est affiché par `02_run_spark.sh` dans les deux cas |

Voir les décisions [D1](00-decisions.md#d1--zones-hdfs-et-immutabilité-de-raw)
et [D14](00-decisions.md#d14--reproductibilité-docker-et-cluster).
