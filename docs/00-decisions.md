# 00 — Registre des décisions

Ce document est la base de justification du projet. Chaque décision est reliée
soit à un fait mesuré sur les données fournies, soit à une contrainte de
l'énoncé ou de l'environnement (Docker du TP 01, cluster du cours).

Les faits mesurés cités ici sont détaillés dans
[07-analyse-des-resultats.md](07-analyse-des-resultats.md).

## Synthèse

| # | Sujet | Décision retenue | Détail |
|---|---|---|---|
| D1 | Zones HDFS | `raw`, `reference`, `processed`, `audit` sous `/user/<id>/datalake` ; `raw` et `reference` jamais réécrits | [01](01-architecture.md) |
| D2 | Schéma et typage | Lecture en `STRING` avec schéma explicite, typage contrôlé colonne par colonne, contrôle d'en-tête | [02](02-schemas-et-qualite.md) |
| D3 | Qualité | Deux niveaux : rejet (ligne inexploitable) et signalement (`dq_flags`) | [02](02-schemas-et-qualite.md) |
| D4 | Rejets | Rejets conservés avec valeurs d'origine et toutes les raisons ; échec du run au-delà de 5 % | [02](02-schemas-et-qualite.md) |
| D5 | Enrichissement | Jointure avec les 6 référentiels ; équipe propriétaire et dépassement SLA recalculés depuis les référentiels | [02](02-schemas-et-qualite.md) |
| D6 | Partitionnement | Sorties partitionnées par `event_date` seul, un fichier par date | [03](03-partitionnement-et-performance.md) |
| D7 | Format | Parquet compressé Snappy | [03](03-partitionnement-et-performance.md) |
| D8 | Performance | Broadcast des référentiels, persistance, 8 partitions de shuffle, `repartition(event_date)`, écrasement dynamique | [03](03-partitionnement-et-performance.md) |
| D9 | Périmètre des KPI | Colonne `environment` partout ; SLA, disponibilité et incidents analysés sur `prod` | [07](07-analyse-des-resultats.md) |
| D10 | Incidents | Fenêtre horaire par application en prod ; seuils calibrés sur la distribution ; fusion des heures consécutives ; comparaison au RTO | [07](07-analyse-des-resultats.md) |
| D11 | Hive | Base dédiée `dora08_<id>`, 17 tables externes (raw, référentiels, processed, audit) | [04](04-hive.md) |
| D12 | HBase | 4 tables ciblées (incidents, statut, requêtes en erreur, dépassements SLA récents), chargées par `ImportTsv` | [05](05-hbase.md) |
| D13 | Audit | Manifeste d'ingestion avec empreintes, résumé de run, contrôles qualité, contrôle des partitions Hive | [06](06-audit-et-tracabilite.md) |
| D14 | Reproductibilité | Scripts numérotés `scripts/0X_xxx.sh docker\|cluster` et `run_all.sh`, configuration par fichier d'environnement | [README](../README.md) |

---

## D1 — Zones HDFS et immutabilité de `raw`

- **Décision.** Toutes les données du projet sont rangées sous
  `B = /user/<id>/datalake`, en quatre zones : `raw` et `reference` (données fournies, chargées telles quelles),
  `processed` (écrite uniquement par Spark) et `audit` (rejets, contrôles,
  résumés de run, manifestes). Le chargement ne remplace jamais un fichier
  existant (pas de `-f` sur `raw`), puis `raw` et `reference` passent en
  lecture seule (`chmod -R a-w`).
- **Alternatives envisagées.** (a) Convertir `raw` en Parquet et supprimer le
  CSV ; (b) écrire les rejets dans `processed` ; (c) un seul dossier de sortie
  par run.
- **Justification.** L'énoncé impose de conserver les données brutes et
  interdit à Spark d'écraser `raw`. Conserver le CSV d'origine (90 fichiers,
  293 Mo) permet de rejouer tout le traitement et de prouver, par empreinte
  SHA-256, que la donnée traitée est celle livrée (voir D13). Séparer `audit`
  de `processed` évite qu'une table analytique expose des lignes rejetées.
- **Conséquences et limites.** Le CSV est relu et reparsé à chaque run (coût
  acceptable à 293 Mo). Dans Docker, `dfs.permissions.enabled=false` rend le
  `chmod` purement indicatif ; il n'est effectif que sur le cluster.

## D2 — Schéma explicite et typage contrôlé

- **Décision.** Les 30 colonnes sont lues en `STRING` avec un schéma déclaré
  (plus une colonne `_corrupt_record`), jamais avec `inferSchema`. Le typage
  est fait ensuite colonne par colonne (`event_ts` en `timestamp`, codes et
  durées en `int`, octets en `bigint`, `is_sla_breach` en `boolean`…). Avant
  tout traitement, l'en-tête de chaque fichier est comparé à l'en-tête attendu ;
  une dérive de schéma fait échouer le run.
- **Alternatives envisagées.** (a) `inferSchema` ; (b) lecture directement
  typée par le lecteur CSV ; (c) mode `FAILFAST`.
- **Justification.** L'énoncé exige un typage explicite. `inferSchema` relit
  les 293 Mo et produit des types dépendant des données reçues. Une lecture
  directement typée transforme silencieusement une valeur invalide en `NULL`
  et perd la valeur d'origine ; en lisant d'abord en texte, on distingue
  « vide » (`missing_<col>`) de « mal formé » (`invalid_<col>`) et on garde la
  valeur brute dans les rejets. `FAILFAST` arrêterait le traitement des
  900 000 lignes à la première ligne fautive.
- **Conséquences et limites.** Les règles de conversion sont écrites à la main
  (module `quality.py`). Le contrôle d'en-tête est strict : l'ajout d'une
  colonne par le producteur bloque le pipeline jusqu'à mise à jour du schéma,
  ce qui est voulu.

## D3 — Deux niveaux de qualité : rejet et signalement

- **Décision.** Une ligne est **rejetée** seulement si elle est inexploitable
  pour les indicateurs : ligne mal formée, champ obligatoire vide, type ou
  plage invalide, environnement ou sévérité inconnus, application inconnue,
  dates incohérentes, doublon d'`event_id`. Les incohérences qui n'empêchent
  pas de compter l'événement sont **signalées** dans `dq_flags` (équipe,
  déploiement, endpoint, sévérité, indicateur SLA, code d'erreur, heure) et la
  ligne reste valide.
- **Alternatives envisagées.** (a) Rejeter toute incohérence ; (b) ne rien
  contrôler au-delà du typage.
- **Justification.** 47,6 % des événements (428 554) citent un déploiement dont
  `deployed_at` est postérieur à l'événement. Les rejeter supprimerait près de
  la moitié des données et ferait échouer tout run (seuil de D4). De même,
  `error_code` est vide pour 89 761 réponses en erreur : c'est une convention
  du producteur, pas une ligne inutilisable. Les champs obligatoires sont ceux
  sans lesquels on ne peut ni identifier, ni dater, ni attribuer, ni mesurer
  un événement.
- **Conséquences et limites.** Les KPI portent sur toutes les lignes valides ;
  `dq_flag_count` permet de les exclure à la demande. Chaque règle a une ligne
  dans `audit/quality_checks`, même à 0. Le choix du niveau d'une règle reste
  un jugement, défendu règle par règle dans
  [02-schemas-et-qualite.md](02-schemas-et-qualite.md).

## D4 — Stockage des rejets et seuil d'échec

- **Décision.** Les rejets sont écrits en Parquet dans
  `audit/rejects/run_id=<run_id>/` avec les 30 valeurs d'origine en texte, le
  fichier source, la date de partition, la ligne corrompue éventuelle, la
  liste **complète** des raisons et leur nombre. Si la part de rejets dépasse
  `--max-reject-ratio` (0,05 par défaut), le run prend le statut
  `FAILED_QUALITY` : rejets et audit sont écrits, `processed` n'est pas
  modifié, code retour 2.
- **Alternatives envisagées.** (a) Filtrer sans conserver ; (b) ne garder que
  la première raison ; (c) écrire `processed` quel que soit le taux.
- **Justification.** L'énoncé demande des règles de rejet et le stockage des
  rejets. Sur les données fournies, 0 ligne est rejetée : le seuil ne gêne
  donc pas un run normal, mais il bloque une livraison corrompue (un décalage
  de colonnes rejetterait 100 % des lignes) avant qu'elle n'écrase des
  partitions saines. Garder toutes les raisons donne un diagnostic complet en
  une lecture.
- **Conséquences et limites.** Un dossier par run : l'historique des rejets
  est conservé. Sans rejet, aucun dossier n'est créé (le contrôle
  `reject_ratio` enregistre 0). Le seuil de 5 % est une convention à adapter.

## D5 — Enrichissement par les référentiels

- **Décision.** Chaque événement typé est joint aux 6 référentiels, avant
  les règles qualité qui en ont besoin (application inconnue, déploiement
  incohérent) :
  application (nom, criticité, tier, région principale, **équipe
  propriétaire** `owner_team_id`), équipe, service, contrat SLA, déploiement ;
  le budget est joint à l'équipe seule, avec l'indicateur
  `budget_year_mismatch`. Le dépassement SLA est **recalculé**
  (`is_sla_breach_calc = response_time_ms > sla_ms`) et sert à tous les KPI.
  Colonnes dérivées : `status_class`, `is_error_4xx`, `is_error_5xx`,
  `sla_overshoot_ms`, `latency_bucket`, `is_primary_region`.
- **Alternatives envisagées.** (a) Faire confiance au `team_id` et à
  `is_sla_breach` du log ; (b) joindre le budget sur (équipe, année) ;
  (c) ne pas dénormaliser et joindre au moment des requêtes Hive.
- **Justification.** Le référentiel est la source de vérité de
  l'attribution : un `team_id` erroné dans un log fausserait les KPI par
  équipe. Aujourd'hui `is_sla_breach` est cohérent avec `sla_ms` sur 100 % des
  lignes, mais le recalcul rend les KPI indépendants du producteur. Le
  référentiel budgétaire ne contient que 2026 alors que 31 jours de logs sont
  en décembre 2025 : une jointure sur l'année perdrait ces jours.
- **Conséquences et limites.** `processed/events` compte 56 colonnes plus la
  partition ; Parquet ne lit que les colonnes demandées. Une modification
  d'un référentiel impose de retraiter les dates concernées.

## D6 — Partitionnement par `event_date` seul, un fichier par date

- **Décision.** `processed/events`, `app_daily_metrics` et
  `team_daily_metrics` sont partitionnés par `event_date` (`STRING`
  `AAAA-MM-JJ`) avec exactement un fichier par date. `incidents` et
  `deployment_metrics`, petits et recalculés sur tout l'historique, ne sont
  pas partitionnés. `raw` garde son découpage d'origine
  `year=/month=/day=`.
- **Alternatives envisagées.** (a) `event_date` + `app_id` ;
  (b) `event_date` + `app_id` + `environment` ; (c) partition par mois ;
  (d) `year/month/day` comme `raw`.
- **Justification.** Toutes les analyses demandées filtrent par date.
  Ajouter `app_id` produirait 90 × 12 = 1 080 partitions d'environ 830
  lignes (2 160 avec l'environnement), des fichiers minuscules face à un bloc
  HDFS de 128 Mo. Un fichier par jour reste petit (10 000 lignes) mais garde
  la correspondance un jour brut → un jour traité et permet de retraiter un
  jour sans toucher aux autres. Une colonne unique au format `AAAA-MM-JJ` se
  trie comme une date et permet `BETWEEN` entre deux mois, ce que trois
  colonnes `year/month/day` rendent pénible.
- **Conséquences et limites.** Un filtre par application lit tout le fichier
  du jour (petit). Les agrégats quotidiens (24 lignes par jour pour les
  applications) forment des fichiers de quelques Ko : c'est le prix de
  l'idempotence par date (voir [03](03-partitionnement-et-performance.md) et
  [08](08-limites-et-evolutions.md)).

## D7 — Format de sortie : Parquet (Snappy)

- **Décision.** Toutes les sorties de `processed` et d'`audit` produites par
  Spark sont en Parquet compressé Snappy (sauf le résumé JSON lisible et les
  exports TSV destinés à HBase). Le type de timestamp Parquet par défaut
  (INT96) est conservé.
- **Alternatives envisagées.** ORC, CSV, Avro, JSON.
- **Justification.** Le TP 06 signale que Hive 4, dans l'image Docker du
  cours, peut échouer à lire des fichiers ORC écrits par Spark
  (incompatibilité ORC/protobuf) et impose Parquet pour ce cas ; Parquet est
  lu sans difficulté par les deux moteurs. Format colonne : une requête qui
  agrège trois colonnes sur 57 ne lit que celles-ci. INT96 est le format de
  timestamp que Hive lit sans configuration supplémentaire.
- **Conséquences et limites.** Fichiers non lisibles à l'œil : d'où le résumé
  de run doublé en JSON. Gain de taille par rapport au CSV : 293 Mo de CSV
  deviennent 80 Mo de Parquet dans `processed/events` (÷ 3,7), alors que la
  table passe de 30 à 57 colonnes avec l'enrichissement.

## D8 — Choix de performance Spark

- **Décision.** Jointures en broadcast explicite des référentiels ;
  persistance `MEMORY_AND_DISK` du DataFrame validé, réutilisé par les
  contrôles, les rejets et les événements ; agrégats calculés en relisant
  `processed/events` en Parquet ; `spark.sql.shuffle.partitions = 8`
  (paramétrable) avec AQE ;
  `repartition("event_date")` avant `partitionBy("event_date")` ;
  `partitionOverwriteMode = dynamic` ; filtres de dates sur les colonnes de
  partition pour bénéficier du *partition pruning*.
- **Alternatives envisagées.** Valeurs par défaut (200 partitions de shuffle,
  jointures choisies par l'optimiseur, pas de cache) ; `coalesce(1)` global ;
  écrasement statique de toute la sortie.
- **Justification.** Le plus gros référentiel a 48 lignes : le diffuser évite
  de redistribuer 900 000 événements. Le conteneur YARN Docker offre
  2 048 Mo et 2 vcores ; avec un exécuteur de 512 Mo, la mémoire unifiée
  utile est d'environ 127 Mo, d'où `MEMORY_AND_DISK` plutôt que
  `MEMORY_ONLY`. 200 partitions de shuffle produiraient des centaines de
  tâches minuscules pour des agrégats de quelques milliers de lignes.
  `repartition("event_date")` place chaque date dans une seule tâche, donc un
  seul fichier par date. L'écrasement dynamique ne remplace que les dates
  retraitées.
- **Conséquences et limites.** Un seul exécuteur dans Docker : le
  parallélisme réel est de 1 cœur. Durée d'un run complet : 40 s en Spark
  local (4 cœurs, 2 Go), 75 s avec 1 cœur et 512 Mo, 212 s sur Docker/YARN
  (1 exécuteur, 1 cœur, 512 Mo) ; un run d'un jour : 34 s sur Docker.

## D9 — Périmètre des indicateurs : `environment` conservé, analyse sur `prod`

- **Décision.** Tous les agrégats gardent la colonne `environment`. Les
  analyses de SLA, de disponibilité et la détection d'incidents portent sur
  `prod` ; `app_status` et `sla_breaches_recent` dans HBase aussi. La table
  HBase des requêtes en erreur garde tous les environnements (usage support).
- **Alternatives envisagées.** (a) Agréger tous environnements confondus ;
  (b) supprimer la préproduction.
- **Justification.** La préproduction représente 25 % des événements. La
  mélanger aux KPI de production fausserait la disponibilité et le respect du
  SLA, qui n'ont de sens contractuel qu'en production. La conserver permet
  quand même de la comparer à la production.
- **Conséquences et limites.** Chaque requête d'analyse doit filtrer
  `environment = 'prod'` ; c'est le cas des requêtes livrées.

## D10 — Définition d'un incident

- **Décision.** Une **fenêtre** est une heure d'une application en
  production. Elle est signalée si elle compte au moins 10 événements **et**
  si son taux de 5xx atteint 25 % **ou** son taux de dépassement SLA atteint
  60 %. Les fenêtres consécutives d'une même application (y compris à minuit)
  sont fusionnées en un **incident** d'identifiant déterministe
  `<app_id>#<AAAAMMJJHH du début>`. Sa durée est comparée au RTO (60 min) :
  sévérité P1 si l'application est critique ou si le RTO est dépassé, P2 si
  elle est `high`, P3 sinon. Les trois seuils sont des options de la ligne de
  commande.
- **Alternatives envisagées.** (a) `p95 > sla_ms` ; (b) seuil absolu de 5xx ;
  (c) détection par jour ; (d) chaque heure = un incident.
- **Justification.** Distribution mesurée sur les 25 920 fenêtres de prod :
  taux de 5xx p99 = 23,1 %, taux de dépassement p99 = 52,2 %. Les seuils de
  25 % et 60 % ne retiennent que la queue au-delà du 99e centile : 159
  fenêtres (0,61 %) pour les 5xx, 37 pour les dépassements, soit un volume
  qu'une équipe peut examiner. La règle `p95 > sla_ms` est inutilisable : le
  ratio p95/SLA médian vaut 2,79, presque toutes les heures seraient en
  incident. Le minimum de 10 événements (médiane : 26 par fenêtre) écarte les
  taux calculés sur trop peu d'événements. Fusionner les heures donne une
  durée comparable au RTO, notion DORA.
- **Conséquences et limites.** Un incident est un signal statistique, pas un
  incident déclaré. Les seuils sont calibrés sur des données synthétiques
  plates (voir [07](07-analyse-des-resultats.md)). Nombre d'incidents : 186
  (193 fenêtres signalées sur 25 920), dont 7 dépassent le RTO ; 177 se
  répètent sur les journées recopiées.

## D11 — Modèle Hive

- **Décision.** Une base par utilisateur, `dora08_<id>` (identifiant assaini :
  tout caractère hors `[A-Za-z0-9_]` devient `_`), située dans
  `/user/<id>/hive/dora08_<id>.db`. 17 tables **externes** : 1 sur `raw`
  (partitionnée `year/month/day`), 6 sur les référentiels, 5 sur `processed`,
  5 sur `audit`. `MSCK REPAIR TABLE` après chaque run Spark et contrôle
  automatique « partitions Hive = dossiers HDFS ».
- **Alternatives envisagées.** (a) Tables gérées ; (b) réutiliser la base du
  TP 06 ; (c) une base partagée par le groupe.
- **Justification.** L'énoncé demande des tables externes : les données
  appartiennent à HDFS et un `DROP TABLE` ne doit rien effacer. Sur le
  cluster partagé, chaque compte (`nom.prenom`) a sa propre base, et `.` ou
  `-` sont interdits dans un nom de base Hive. Une nouvelle base évite de
  réutiliser sans le savoir des tables du TP 06 aux schémas différents.
- **Conséquences et limites.** Les partitions doivent être réparées après
  chaque run (`06_repair_partitions.hql`, appelé par `03_create_hive.sh`).
  Dans Docker, Hive s'exécute en MapReduce : `hive/00_settings_docker.hql`
  active le mode local pour les petites lectures (moins de 64 Mo et de 100
  fichiers) ; au-delà, une requête prend des dizaines de secondes.

## D12 — Modèle HBase

- **Décision.** 4 tables dans le namespace `dora08_<id>` :
  `incidents` (clé `<app_id>#<AAAAMMJJHH>`), `app_status` (clé `app_id`,
  une version par jour), `error_requests` (clé `<sel>#<request_id>`, sel =
  2 premiers caractères hexadécimaux du MD5), `sla_breaches_recent`
  (clé `<app_id>#<timestamp inversé>#<event_id>`). Spark produit des exports
  TSV, chargés par `ImportTsv`. Chaque ligne pointe vers la partition HDFS
  d'origine.
- **Alternatives envisagées.** (a) Copier tous les événements dans HBase ;
  (b) clé = `request_id` brut ; (c) connecteur Spark-HBase ; (d) écriture via
  Thrift/happybase.
- **Justification.** L'énoncé interdit une copie complète. Le modèle retenu
  stocke environ 87 000 lignes (dont 71 619 requêtes 5xx) pour 900 000
  événements, avec 9 à 19 colonnes au lieu de 57. `request_id` est
  séquentiel : utilisé tel quel, il concentrerait les écritures sur une seule
  région ; le sel MD5 est recalculable par le client, la lecture reste un
  `get`. `ImportTsv` est fourni avec HBase et tourne sur YARN, sans
  dépendance supplémentaire, dans Docker comme sur le cluster.
- **Conséquences et limites.** Seules les requêtes 5xx sont consultables par
  `request_id` dans HBase ; les autres se cherchent dans Hive en ciblant la
  partition déduite de l'identifiant. Les tables sont recréées à chaque
  chargement.

## D13 — Audit et traçabilité

- **Décision.** Quatre niveaux de traces : (1) manifeste d'ingestion par
  fichier (chemin, taille, lignes, SHA-256, checksum HDFS, date, auteur) ;
  (2) résumé de run Spark en Parquet et JSON (`run_id`, identifiant YARN,
  paramètres, horaires, fichiers lus, compteurs valides/rejetés/signalés,
  détail par règle, nombre d'incidents, chemins produits) ; (3) une ligne de
  contrôle qualité par règle ; (4) contrôle des partitions Hive. Chaque ligne
  produite porte le `run_id` qui l'a écrite.
- **Alternatives envisagées.** Logs YARN seuls ; un fichier texte par run.
- **Justification.** L'énoncé demande des traces permettant d'expliquer une
  exécution, et le contexte DORA impose de pouvoir prouver ce qui a été
  traité. Les 90 fichiers bruts font chacun environ 3,3 Mo : les hacher coûte
  peu et prouve que la donnée HDFS est la donnée livrée. Les logs YARN sont
  purgés ; l'audit dans HDFS reste interrogeable dans Hive.
- **Conséquences et limites.** L'audit grossit d'un dossier par run (petits
  fichiers). Voir [06-audit-et-tracabilite.md](06-audit-et-tracabilite.md).

## D14 — Reproductibilité Docker et cluster

- **Décision.** Un seul code, deux fichiers de configuration
  (`conf/docker.env`, `conf/cluster.env`). Scripts numérotés
  `scripts/0X_xxx.sh docker|cluster` et `scripts/run_all.sh docker|cluster`
  qui enchaîne chargement HDFS, Spark, Hive et HBase avec arrêt à la
  première erreur. Tous les scripts sont rejouables sans effet de bord
  (fichiers existants ignorés, écrasement dynamique, `DROP/CREATE` des tables
  externes, recréation des tables HBase).
- **Alternatives envisagées.** Commandes à copier depuis la documentation ;
  un notebook ; un orchestrateur (Airflow, Oozie) absent des deux
  environnements.
- **Justification.** L'énoncé exige que l'enseignant puisse relancer le projet
  sur Docker ou sur le cluster à partir de `datalake/`. Les deux
  environnements diffèrent : dépôt non monté dans le conteneur (copie par
  `docker cp`), utilisateurs `nom.prenom` sur le cluster, file YARN
  `students`, mode `client` contre `cluster`, ressources 512 Mo contre 1 Go.
- **Conséquences et limites.** Pas d'ordonnancement ni de reprise
  automatique ; un run concurrent sur la même base n'est pas protégé par un
  verrou (voir [08](08-limites-et-evolutions.md)).
