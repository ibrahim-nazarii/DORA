# 09 — Démonstration de 10 minutes

Principe : montrer des **preuves**, pas du code. Le run complet a été fait la
veille ; en direct, on lance seulement un run d'une journée (retraitement
incrémental) et on interroge les résultats.

Les commandes ci-dessous sont celles de Docker (`hadoop`, base
`/user/hadoop/datalake`, base Hive et namespace `dora08_hadoop`). Sur le
cluster, remplacer `docker` par `cluster`, `hadoop` par `nom.prenom` dans les
chemins et `dora08_hadoop` par `dora08_nom_prenom`.

## 1. Préparation

### La veille (J−1)

1. Run complet, dans le conteneur depuis `~/projet-dora` :
   `mkdir -p docs/captures && scripts/run_all.sh docker 2>&1 | tee docs/captures/run_all_docker.txt`.
2. Répétition chronométrée du run d'une journée (section 2, minute 2:00).
   Durée : 34 s sur Docker/YARN (12 s en Spark local). **Si elle dépasse 2 minutes, ne pas
   la lancer en direct** : montrer l'audit du run de répétition.
3. Noter dans ce document le `run_id` du run complet et les durées ; vérifier
   que l'incident `payment-api#2026022013` et la requête
   `req-20260220-00000282` (identifiants de `hbase/02_demo_lookups.rb`) sont
   bien présents, sinon en choisir d'autres dans `processed_incidents`.
4. Produire les captures du plan B (section 4).
5. Vérifier que les volumes affichés sont identiques à ceux de
   [07-analyse-des-resultats.md](07-analyse-des-resultats.md). Durées de
   référence mesurées sur Docker le 10/12/2026 : chargement HDFS 40 s, Spark
   complet 3 min 48 s (soumission comprise), tables Hive 21 s, HBase 1 min
   49 s, démo `--quick` 9 s, `10_analyses.hql` 98 s, `11_partition_pruning.hql`
   54 s, `12_lookup_examples.hql` 9 s.

### 30 minutes avant

```bash
cd big-data/tp/01-big-data-hadoop && docker compose up -d     # sur l'hôte
docker exec -it --user hadoop tp-hadoop bash                  # dans chaque terminal
hdfs dfsadmin -report | head -5 ; yarn node -list ; yarn application -list
echo "status 'simple'" | hbase shell -n
```

Aucune autre application ne doit occuper YARN. Ouvrir, police agrandie :

| Fenêtre | Contenu |
|---|---|
| T1 | shell dans `~/projet-dora` (run Spark) |
| T2 | shell dans `~/projet-dora` (commandes HDFS) |
| T3 | `beeline -u 'jdbc:hive2://localhost:10000/default;auth=noSasl' -n hadoop -i hive/00_settings_docker.hql` puis `USE dora08_hadoop;` |
| T4 | `hbase shell` |
| Navigateur | YARN http://localhost:8088, NameNode http://localhost:9870, HBase http://localhost:16010 |

## 2. Déroulé minute par minute

| Temps | Qui | Sujet | Message clé |
|---|---|---|---|
| 0:00–0:45 | P1 | Contexte, schéma d'architecture | 900 000 événements, 4 zones, Spark écrit, Hive lit, HBase indexe |
| 0:45–2:00 | P1 | Zones HDFS et ingestion | `raw` intact et prouvé par empreinte |
| 2:00–3:30 | P1 | Run Spark d'une journée | un seul dossier lu, une seule partition réécrite |
| 3:30–4:30 | P1 | Qualité | 0 rejet, deux anomalies réelles signalées, journées recopiées détectées |
| 4:30–7:00 | P2 | Hive | partitions = dossiers, *pruning* prouvé, KPI plats expliqués |
| 7:00–9:00 | P3 | HBase | 4 cas d'accès, RowKey, moins de 10 % des lignes |
| 9:00–10:00 | P3 | Traçabilité de bout en bout, limites | d'un incident HBase jusqu'au run qui l'a produit |

### 0:00–0:45 — Contexte (P1)

Afficher le schéma de [01-architecture.md](01-architecture.md). Phrase
d'ouverture : « 90 jours de logs, 12 applications ; une chaîne rejouable sur
Docker et sur le cluster avec une seule commande, `run_all.sh`. »

### 0:45–2:00 — HDFS (P1, T2)

```bash
hdfs dfs -ls /user/hadoop/datalake
hdfs dfs -count /user/hadoop/datalake/raw/application_logs /user/hadoop/datalake/processed/events
hdfs dfs -ls /user/hadoop/datalake/processed/events | head -4
hdfs dfs -cat '/user/hadoop/datalake/audit/ingestion_manifest/load_id=*/manifest.csv' | head -3
```

À dire : 90 fichiers bruts, 90 dossiers `event_date=` avec un fichier
chacun ; le manifeste donne SHA-256 et checksum HDFS de chaque fichier.

### 2:00–3:30 — Spark (P1, T1)

```bash
scripts/02_run_spark.sh docker --start-date 2026-01-15 --end-date 2026-01-15
```

Pendant l'exécution : montrer l'application `dora-tp08-pipeline` dans YARN
(http://localhost:8088). À dire : le filtre porte sur les colonnes de
partition, donc 1 fichier lu sur 90 ; l'écrasement dynamique ne remplace que
`event_date=2026-01-15`. À la fin, lire le résumé affiché (statut, lignes
lues, rejetées, signalées, incidents, `run_id`).

### 3:30–4:30 — Qualité (P1, T3)

```sql
SELECT rule_id, rule_type, affected_rows, total_rows, status
FROM audit_quality_checks
WHERE run_id = '<run_id du run complet>' AND status <> 'OK';
```

À dire : 0 rejet ; `event_before_deployment` (428 554) et
`missing_error_code` (89 761) signalés sans rejet : rejeter le premier
supprimerait près de la moitié des données, le second est une convention du
producteur ; `day_content_fingerprint` en `WARN` : 31 journées distinctes pour
90 jours.

### 4:30–7:00 — Hive (P2, T3 puis T2)

```sql
SHOW PARTITIONS processed_events;
DESCRIBE FORMATTED processed_events PARTITION (event_date='2026-01-15');
```

Montrer la ligne `Location`, puis dans T2 :
`hdfs dfs -ls /user/hadoop/datalake/processed/events/event_date=2026-01-15`.

Preuve du *pruning* (version abrégée des requêtes B4 et B3 de
`hive/11_partition_pruning.hql` ; `EXPLAIN` n'exécute aucun job, la réponse
est immédiate) :

```sql
EXPLAIN DEPENDENCY
SELECT COUNT(*) FROM processed_events WHERE app_id = 'payment-api';
EXPLAIN DEPENDENCY
SELECT COUNT(*) FROM processed_events
WHERE event_date = '2026-01-15' AND app_id = 'payment-api';
```

À dire : 90 partitions dans `input_partitions` contre 1.

Une requête analytique (version abrégée de Q2a de `hive/10_analyses.hql`),
lancée pendant l'explication ; elle lit 90 petits fichiers d'indicateurs et
reste en mode local :

```sql
SELECT app_id,
       SUM(error_5xx_count) / SUM(event_count) AS taux_5xx,
       SUM(error_4xx_count) / SUM(event_count) AS taux_4xx
FROM processed_app_daily_metrics
WHERE environment = 'prod'
GROUP BY app_id
ORDER BY taux_5xx DESC;
```

À dire : 7,6 % à 8,4 % pour toutes les applications : données plates, le
classement n'est pas un diagnostic.

Puis les incidents (petite table, réponse rapide), pour annoncer ceux que
P3 va retrouver dans HBase :

```sql
SELECT incident_id, start_ts, duration_minutes, severity, trigger_type, rto_breached
FROM processed_incidents
ORDER BY duration_minutes DESC, start_ts
LIMIT 5;
```

### 7:00–9:00 — HBase (P3, T4)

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

À dire : chaque accès est un `get` ou un `scan` de préfixe ; le sel `85` est
recalculé à partir du `request_id` (réponse 500 de `payment-api` pendant
l'incident du 20 février à 13 h) ; les dépassements sortent du plus récent au
plus ancien grâce au timestamp inversé ; environ 87 000 lignes dans HBase pour
900 000 événements.

Variante sans saisie : `scripts/05_demo.sh docker --quick` (dans T1) exécute
deux requêtes Hive rapides puis `hbase/02_demo_lookups.rb`, qui enchaîne les
mêmes recherches et les comptages des quatre tables.

### 9:00–10:00 — Traçabilité et limites (P3, T2 et T3)

Depuis l'incident affiché dans HBase, suivre `links:evidence_path` et
`links:detected_run_id` :

```bash
hdfs dfs -ls <evidence_path affiché par HBase>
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

À dire : le 15 janvier porte le `run_id` du run de la démo, le 14 celui du run
complet : seule la partition retraitée a changé. Conclure par trois limites
(données plates, journées recopiées, déploiements incohérents) et la
première évolution (ordonnancement quotidien), voir
[08-limites-et-evolutions.md](08-limites-et-evolutions.md).

## 3. Questions probables

| Question | Réponse courte | Qui |
|---|---|---|
| Pourquoi ne pas partitionner aussi par application ? | 1 080 fichiers d'environ 830 lignes ; un jour = un petit fichier suffit | P2 |
| Pourquoi Parquet et pas ORC ? | Hive 4 de l'image Docker peut échouer à lire l'ORC écrit par Spark (TP 06) ; Parquet fonctionne partout | P2 |
| 0 rejet : les règles servent-elles ? | oui, testées sur des lignes invalides ; seuil de 5 % contre une livraison corrompue | P1 |
| Pourquoi ne pas rejeter les déploiements incohérents ? | 47,6 % des lignes ; l'événement reste mesurable | P1 |
| Comment garantir un fichier par partition ? | `repartition("event_date")` avant `partitionBy` | P1 |
| Que se passe-t-il si l'on relance ? | fichiers bruts ignorés, dates remplacées, nouveau `run_id`, tables recréées | P3 |
| Pourquoi un sel dans `error_requests` ? | `request_id` séquentiel : point chaud ; sel recalculable, `get` direct | P3 |
| Pourquoi pas de TTL ? | horodatages historiques ; « récent » est relatif au jeu de données | P3 |
| Les incidents sont-ils de vraies pannes ? | non, des fluctuations au-delà du 99e centile ; on démontre le mécanisme | P2 |
| Comment prouver partitions Hive = dossiers HDFS ? | contrôle automatique écrit dans `audit_hive_partition_checks`, `DESCRIBE FORMATTED`, `EXPLAIN DEPENDENCY` | P2 |
| Différence entre Docker et cluster ? | mode `client` contre `cluster`, file `students`, ressources ; même code, autre fichier `.env` | P3 |

## 4. Plan B

| Incident pendant la démo | Réaction |
|---|---|
| Cluster inaccessible ou file `students` saturée | basculer sur Docker, démarré et chargé avant la séance |
| Run Spark trop long ou en échec | ne pas attendre : montrer `audit/runs_json` du run de répétition et sa capture |
| Requête Hive lente (MapReduce) | garder `EXPLAIN DEPENDENCY`, `SHOW PARTITIONS`, `DESCRIBE FORMATTED` (instantanés) ; montrer la capture de la requête |
| HBase indisponible | montrer la capture `docs/captures/demo_docker.txt` |
| Plus rien ne fonctionne | dérouler le même plan sur les captures, dans le même ordre et le même minutage |

Captures à produire la veille dans `docs/captures/` (le run complet a déjà
produit `run_all_docker.txt`). Une seule commande exécute
`hive/10_analyses.hql`, `hive/11_partition_pruning.hql` et
`hbase/02_demo_lookups.rb` :

```bash
scripts/05_demo.sh docker --pruning 2>&1 | tee docs/captures/demo_docker.txt
```

Copier ensuite le dossier sur l'hôte
(`docker cp tp-hadoop:/home/hadoop/projet-dora/docs/captures docs/`) et y
ajouter des copies d'écran : application Spark terminée dans YARN, dossier
`processed/events` dans le NameNode, tables et régions dans l'interface
HBase.
