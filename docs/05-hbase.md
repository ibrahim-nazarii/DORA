# 05 — Modèle HBase

Décision liée : [D12](00-decisions.md#d12--modèle-hbase).

## 1. Principe

HBase sert d'**index de consultation rapide**, pas d'entrepôt : il ne contient
que les lignes utiles à une recherche par clé, et chaque ligne renvoie vers la
partition HDFS (donc la table Hive) qui contient le détail. Les analyses
restent dans Hive.

- Namespace : `dora08_<id>` (`dora08_hadoop` dans Docker).
- Création : `hbase/01_create_tables.rb` (le script remplace `__NS__` par le
  namespace) ; chargement : `scripts/04_load_hbase.sh docker|cluster`.
- Source : exports TSV produits par Spark dans
  `B/processed/hbase_export/<table>/`, chargés par `ImportTsv` (MapReduce sur
  YARN, outil fourni avec HBase).

## 2. Cas d'accès retenus

| Besoin (énoncé) | Table | Opération |
|---|---|---|
| Rechercher un incident par identifiant | `incidents` | `get` sur `<app_id>#<AAAAMMJJHH>` |
| Lister les incidents d'une application sur une période courte | `incidents` | `scan` sur le préfixe `<app_id>#` borné par deux dates |
| Connaître le dernier statut connu d'une application | `app_status` | `get` sur `app_id` (dernière version) |
| Voir l'historique récent du statut | `app_status` | `get` avec `VERSIONS => 7` |
| Retrouver une requête en erreur par `request_id` | `error_requests` | `get` sur `<sel>#<request_id>` |
| Identifier les dépassements SLA récents d'une application | `sla_breaches_recent` | `scan` préfixe `<app_id>#`, les plus récents d'abord |

Hors HBase, par choix : une requête non 5xx, ou tous les événements d'une
application sur quelques heures, se cherchent dans Hive en ne lisant qu'une
partition (`hive/12_lookup_examples.hql`, parties A et C ; voir
[04-hive.md](04-hive.md#6-recherche-par-request_id)).

## 3. Tables

| Table | RowKey | Familles (versions) | Pré-découpage | Lignes attendues |
|---|---|---|---|---|
| `incidents` | `<app_id>#<AAAAMMJJHH>` ex. `payment-api#2026022013` | `info` (1), `state` (5), `links` (1) | `c`, `f`, `m`, `p` | 186 |
| `app_status` | `<app_id>` ex. `payment-api` | `state` (7), `links` (1) | aucun | 12 lignes, 84 versions (12 applications × 7 jours) |
| `error_requests` | `<sel>#<request_id>` ex. `85#req-20260220-00000282` | `r` (1), `l` (1) | 16 régions `10`…`f0` | 71 619 |
| `sla_breaches_recent` | `<app_id>#<9999999999 − epoch>#<event_id>` | `b` (1), `l` (1) | `c`, `f`, `m`, `p` | ≈ 15 000 à 16 000 |

Colonnes (ordre de l'import) :

| Table | Colonnes |
|---|---|
| `incidents` | `info:` app_id, app_name, team_id, criticality, start_ts, end_ts, duration_minutes, window_count, event_count, error_5xx_count, max_error_5xx_rate, max_sla_breach_rate, rto_minutes, rto_breached — `state:` status, severity, trigger_type — `links:` evidence_path, detected_run_id |
| `app_status` | `state:` status (`OK` ou `DEGRADED`), day, event_count, error_5xx_rate, sla_breach_rate, p95_response_time_ms, incident_window_count — `links:` metrics_path, last_incident_id |
| `error_requests` | `r:` request_id, app_id, event_ts, status_code, error_code, severity, response_time_ms, endpoint, environment, team_id, trace_id — `l:` event_id, hdfs_partition_path |
| `sla_breaches_recent` | `b:` event_ts, request_id, response_time_ms, sla_ms, sla_overshoot_ms, status_code, endpoint, severity — `l:` hdfs_partition_path |

## 4. Justification des RowKey

**`incidents` — `<app_id>#<AAAAMMJJHH>`.** L'identifiant est déterministe :
le même incident garde la même clé d'un run à l'autre (idempotence). Le
préfixe `app_id` regroupe les incidents d'une application et la date les trie
chronologiquement : « incidents de `payment-api` du 15 au 20 janvier » est un
seul `scan` borné. Deux incidents d'une même application ne peuvent pas
commencer à la même heure (les heures consécutives sont fusionnées) : la clé
est unique.

**`app_status` — `app_id` + versions.** Douze applications, douze lignes. Le
statut de chaque jour est écrit comme une **version** horodatée du jour à
23:59:59 UTC (`HBASE_TS_KEY` d'`ImportTsv`) : un `get` simple renvoie le
dernier statut connu, `VERSIONS => 7` renvoie la semaine. C'est l'usage
naturel du versionnement HBase vu au TP 07, sans multiplier les lignes.

**`error_requests` — `<sel>#<request_id>`.** `request_id` est unique (aucun
doublon mesuré) mais séquentiel (`req-AAAAMMJJ-NNNNNNNN`). Utilisé tel quel,
toutes les écritures d'une journée tomberaient dans la même région (point
chaud). Le sel est constitué des 2 premiers caractères hexadécimaux du MD5 de
l'identifiant : il répartit uniformément les lignes sur 16 régions
pré-découpées, et le client le **recalcule** à partir du `request_id` : la
lecture reste un `get` direct.

```text
req-20260220-00000282  →  md5 = 85…  →  rowkey 85#req-20260220-00000282
```

**`sla_breaches_recent` — `<app_id>#<timestamp inversé>#<event_id>`.** Le
préfixe permet un `scan` par application ; le timestamp inversé
(`9999999999 − epoch`, sur 10 chiffres) place les dépassements les plus
récents en tête, donc `LIMIT 10` donne les 10 derniers ; `event_id` garantit
l'unicité de deux événements de la même seconde.

**Écarté** : `trace_id` et `session_id` comme clé (valeurs aléatoires qui se
répètent entre applications et entre jours), clé commençant par un timestamp
(toutes les écritures sur la dernière région, et pas de filtre par
application).

## 5. Familles de colonnes

Deux ou trois familles par table, séparées selon l'usage :

| Famille | Contenu | Versions |
|---|---|---|
| `info`, `r`, `b` | description de l'objet, figée | 1 |
| `state` | statut susceptible d'évoluer (incident requalifié, statut quotidien) | 5 (incidents), 7 (app_status) |
| `links`, `l` | pointeurs vers HDFS et vers le run qui a produit la ligne | 1 |

Des familles peu nombreuses limitent le nombre de fichiers et de *flushes*
par région. Les noms courts (`r`, `l`, `b`) réduisent la taille stockée, car
le nom de famille est répété dans chaque cellule.

## 6. Liens vers HDFS, Hive et l'audit

| Colonne HBase | Pointe vers | Utilisation |
|---|---|---|
| `incidents` `links:evidence_path` | `B/processed/events/event_date=<jour>` | partition contenant les événements de l'incident (table `processed_events`) |
| `incidents` `links:detected_run_id` | `audit_runs.run_id` | run qui a détecté l'incident |
| `app_status` `links:metrics_path` | `B/processed/app_daily_metrics/event_date=<jour>` | KPI détaillés du jour |
| `app_status` `links:last_incident_id` | clé de `incidents` | dernier incident connu à cette date |
| `error_requests` `l:hdfs_partition_path`, `l:event_id` | partition de `processed_events` et identifiant | détail complet de la requête (57 colonnes) |
| `sla_breaches_recent` `l:hdfs_partition_path` | partition de `processed_events` | idem |

## 7. Volumétrie : pas de copie complète

| | Lignes | Colonnes |
|---|---:|---:|
| `processed_events` (HDFS) | 900 000 | 57 |
| HBase, 4 tables | ≈ 87 000 (< 10 %) | 9 à 19 |

`error_requests` représente l'essentiel : ce sont toutes les réponses 5xx
(≈ 8 % des événements), tous environnements confondus, car le support
cherche une requête en erreur quel que soit l'environnement.

## 8. Exemples (shell HBase)

```ruby
get 'dora08_hadoop:incidents', 'payment-api#2026022013'
scan 'dora08_hadoop:incidents', {STARTROW => 'payment-api#', STOPROW => 'payment-api$'}
get 'dora08_hadoop:app_status', 'payment-api', {COLUMN => 'state:status', VERSIONS => 7}
get 'dora08_hadoop:error_requests', '85#req-20260220-00000282'
scan 'dora08_hadoop:sla_breaches_recent', {STARTROW => 'payment-api#', STOPROW => 'payment-api$', LIMIT => 10}
```

`$` suit `#` dans la table ASCII : `STOPROW => 'payment-api$'` borne le scan
au préfixe `payment-api#`.

Les identifiants sont ceux de `hbase/02_demo_lookups.rb`, obtenus en
appliquant la règle d'incident aux CSV fournis : la fenêtre `payment-api` du
20 février 2026 à 13 h compte 22 événements de production dont 6 réponses
5xx (27,3 % ≥ 25 %), alors que 12 h et 14 h restent sous les seuils ; la
requête `req-20260220-00000282` est une réponse 500 (`DEPENDENCY_DOWN`) de
cette heure-là. Leur présence dans HBase est à vérifier après exécution
(`SELECT incident_id FROM processed_incidents`). Le script enchaîne ces
recherches, sel compris (`Digest::MD5.hexdigest(id)[0,2]`).

## 9. Limites et alternatives écartées

| Limite | Conséquence | Contournement |
|---|---|---|
| Seules les requêtes 5xx sont dans `error_requests` | une requête 2xx ou 4xx n'est pas trouvée dans HBase | Hive sur une seule partition (`12_lookup_examples.hql`) |
| `app_status` et `sla_breaches_recent` couvrent les 7 derniers jours **du jeu de données** (pas de l'horloge) | historique plus ancien absent | Hive (`processed_app_daily_metrics`) |
| Pas de TTL | les données sont historiques (février 2026) : un TTL fondé sur l'horloge les supprimerait aussitôt ou garderait une fenêtre sans rapport avec le jeu | tables recréées à chaque chargement |
| Tables supprimées et recréées à chaque chargement | indisponibilité de quelques minutes, pas d'incrémental | acceptable pour un index reconstruit après chaque run |
| Le sel empêche un scan par date de requête | « toutes les requêtes 5xx du 15 janvier » demanderait 256 scans | ce n'est pas un cas d'accès : Hive y répond |
| Pré-découpage de `incidents` pour ≈ 200 lignes | sans effet mesurable à ce volume | montre le principe ; utile à plus grande échelle |
| Chargement par `Put` (`ImportTsv` sans `bulk.output`) | plus lent qu'un chargement de HFiles | suffisant pour 87 000 lignes ; évolution dans [08](08-limites-et-evolutions.md) |

Alternatives écartées : copie de tous les événements (interdite par l'énoncé
et redondante avec Parquet) ; connecteur Spark-HBase (non installé, versions
à aligner sur les deux environnements) ; écriture par Thrift/happybase
(service Thrift non garanti, dépendance Python supplémentaire).
