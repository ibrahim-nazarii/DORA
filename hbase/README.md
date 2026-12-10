# HBase — tables d'accès rapide

HBase ne contient que des vues ciblées produites par Spark (exports TSV de
`processed/hbase_export/`), jamais une copie des 900 000 événements. Les
données complètes restent dans HDFS : chaque ligne HBase porte un lien vers
la partition HDFS qui sert de preuve. Justification détaillée :
[docs/05-hbase.md](../docs/05-hbase.md).

Namespace : `dora08_<utilisateur assaini>` (`dora08_hadoop` dans Docker). Les
scripts contiennent le marqueur `__NS__`, remplacé par `sed` au lancement.

## Tables

| Table | RowKey | Familles (versions) | Accès servi | Lignes (jeu fourni) |
|---|---|---|---|---|
| `incidents` | `<app_id>#<yyyyMMddHH du début>` | `info` (1), `state` (5), `links` (1) | incident par identifiant ; incidents d'une application par préfixe | 186 |
| `app_status` | `<app_id>` | `state` (7), `links` (1) | dernier statut connu ; historique des 7 derniers jours en versions | 12 lignes, 84 versions |
| `error_requests` | `<sel>#<request_id>`, sel = 2 premiers caractères hexadécimaux de `md5(request_id)` | `r` (1), `l` (1) | requête en erreur 5xx par `request_id` | 71 619 |
| `sla_breaches_recent` | `<app_id>#<9999999999 − epoch(event_ts)>#<event_id>` | `b` (1), `l` (1) | derniers dépassements SLA d'une application, plus récents en premier | 15 666 |

- Liens vers HDFS : `links:evidence_path` (incident → partition `processed/events`),
  `links:metrics_path` (statut → partition `processed/app_daily_metrics`),
  `l:hdfs_partition_path` (requête ou dépassement → partition `processed/events`).
- Pré-découpage : `incidents` et `sla_breaches_recent` en 5 régions sur l'initiale
  de l'application (`c`, `f`, `m`, `p`) ; `error_requests` en 16 régions sur le sel.
- `app_status` : l'horodatage HBase de chaque cellule est la fin de la journée
  (colonne `HBASE_TS_KEY` de l'export), chaque jour devient donc une version.
- Pas de TTL : les horodatages sont historiques (2025-2026) et seraient expirés
  immédiatement ; la fenêtre « récente » (7 derniers jours des données) est
  appliquée par Spark à l'export.
- Compression `NONE` : aucune bibliothèque native requise, même script partout.

## Chargement

```bash
scripts/04_load_hbase.sh docker      # ou : cluster
```

1. vérifie les 4 exports (présence, nombre de colonnes par ligne) avant de
   toucher aux tables ;
2. exécute `01_create_tables.rb` (`hbase shell -n`) : namespace créé s'il
   manque, tables supprimées puis recréées (rechargement rejouable) ;
3. lance un `ImportTsv` (job MapReduce sur YARN, file `students` sur le
   cluster) par table, avec `importtsv.skip.bad.lines=false` : une ligne
   mal formée fait échouer le chargement au lieu d'être ignorée ;
4. compare le nombre de lignes HBase au nombre de clés distinctes de chaque
   export.

## Démonstration

```bash
scripts/05_demo.sh docker --quick    # requêtes Hive rapides puis 02_demo_lookups.rb
```

Ou directement dans le conteneur :

```bash
sed 's/__NS__/dora08_hadoop/g' hbase/02_demo_lookups.rb > /tmp/demo.rb
hbase shell /tmp/demo.rb
```

Identifiants réels utilisés (calculés sur les CSV fournis) :

| Identifiant | Intérêt |
|---|---|
| `payment-api#2026022013` | incident d'une application critique (P1), le 20/02/2026 à 13 h |
| `datalake-ingest#2026020210` | 2 fenêtres consécutives : 120 min, au-delà du RTO de 60 min |
| `req-20260220-00000282` | erreur 500 de `payment-api` à 13:44 pendant cet incident ; sel `85` |

Commandes équivalentes dans `hbase shell` :

```ruby
get 'dora08_hadoop:incidents', 'payment-api#2026022013'
scan 'dora08_hadoop:incidents', { STARTROW => 'payment-api#', STOPROW => 'payment-api$' }
get 'dora08_hadoop:app_status', 'payment-api', { COLUMN => 'state:status', VERSIONS => 7 }
get 'dora08_hadoop:error_requests', '85#req-20260220-00000282'
scan 'dora08_hadoop:sla_breaches_recent', { STARTROW => 'payment-api#', STOPROW => 'payment-api$', LIMIT => 10 }
```

`STOPROW => 'payment-api$'` borne le préfixe : `$` suit `#` dans la table ASCII.

Les scripts `.rb` sont en ASCII (sans accents) : selon la locale du conteneur,
le shell HBase peut lire les fichiers en US-ASCII.
