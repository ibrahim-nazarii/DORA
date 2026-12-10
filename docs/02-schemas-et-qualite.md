# 02 — Schémas et qualité des données

Décisions liées :
[D2](00-decisions.md#d2--schéma-explicite-et-typage-contrôlé),
[D3](00-decisions.md#d3--deux-niveaux-de-qualité--rejet-et-signalement),
[D4](00-decisions.md#d4--stockage-des-rejets-et-seuil-déchec),
[D5](00-decisions.md#d5--enrichissement-par-les-référentiels).

## 1. Lecture des logs bruts

- Lecture CSV avec en-tête, **schéma déclaré** (`RAW_LOG_SCHEMA` : 30 colonnes
  `STRING` + `_corrupt_record`), mode `PERMISSIVE`. Jamais d'`inferSchema`.
- Les colonnes de partition `year`, `month`, `day` restent du texte
  (`partitionColumnTypeInference` désactivé) : `month=01` ne devient pas `1`.
- Chaque ligne garde son fichier d'origine (`source_file`) et la date de sa
  partition (`partition_date = year-month-day`).
- **Contrôle d'en-tête** avant traitement : toutes les lignes commençant par
  `event_id,` doivent être identiques à l'en-tête attendu. Sinon le run
  s'arrête avec le statut `FAILED` (« schema drift »).

## 2. Schéma typé

| Colonne | Type cible | Règle de conversion | Obligatoire |
|---|---|---|---|
| `event_id` | string | texte nettoyé (`trim`) | oui |
| `event_ts` | timestamp | `to_timestamp(…, "yyyy-MM-dd'T'HH:mm:ss")`, sans fuseau, interprété en UTC | oui |
| `event_date` | string (partition) | contrôlée par `to_date(…, "yyyy-MM-dd")` | oui |
| `event_hour` | int | conversion, plage 0..23 | |
| `app_id` | string | doit exister dans `applications` | oui |
| `team_id` | string | comparé au référentiel | |
| `service_name`, `endpoint` | string | comparés au référentiel `services` | |
| `environment` | string | `prod` ou `preprod` | oui |
| `region`, `event_type`, `user_type`, `channel`, `dependency`, `host`, `pod_name`, `message` | string | texte nettoyé | |
| `severity` | string | `INFO`, `WARN` ou `ERROR` | |
| `status_code` | int | plage 100..599 | oui |
| `response_time_ms` | int | ≥ 0 | oui |
| `bytes_in`, `bytes_out` | bigint | ≥ 0 | |
| `request_id` | string | texte nettoyé | oui |
| `trace_id`, `session_id` | string | conservés, non utilisés pour corréler (voir [07](07-analyse-des-resultats.md)) | |
| `deployment_id`, `build_version` | string | comparés au référentiel `deployments` | |
| `retry_count` | int | ≥ 0 | |
| `error_code` | string | `NULL` si vide | |
| `is_sla_breach` | boolean | `true` / `false` uniquement (casse ignorée) | |

Une valeur est **invalide** lorsqu'elle est non vide mais que sa conversion
donne `NULL` : on distingue ainsi « absent » de « mal formé ».

**Champs obligatoires** : ceux sans lesquels l'événement ne peut être ni
identifié (`event_id`, `request_id`), ni daté (`event_ts`, `event_date`), ni
attribué (`app_id`, `environment`), ni mesuré (`status_code`,
`response_time_ms`). Les autres champs vides n'empêchent pas le calcul des
indicateurs.

Référentiels : lus avec des schémas typés (`budget_year` int, montants
bigint, `run_budget_ratio` double, `sla_ms` int, `availability_target`
double, `rto_minutes`/`rpo_minutes` int). `deployed_at` est lu en texte,
comme dans la table Hive, puis converti en timestamp lors de l'enrichissement.

## 3. Règles de rejet (REJECT)

Une ligne rejetée sort des données traitées. Toutes les raisons qui
s'appliquent sont listées, dans cet ordre.

| # | Raison | Condition | Pourquoi rejeter |
|---|---|---|---|
| 1 | `malformed_row` | nombre de colonnes incorrect (`_corrupt_record` non nul) | valeurs décalées : aucune n'est fiable |
| 2 | `missing_<col>` | champ obligatoire vide | événement non identifiable, non datable ou non mesurable |
| 3 | `invalid_<col>` | conversion impossible (`event_ts`, `event_date`, `event_hour`, `status_code`, `response_time_ms`, `bytes_in`, `bytes_out`, `retry_count`, `is_sla_breach`) | une mesure fausse fausserait les agrégats |
| 4 | `invalid_status_code_range`, `negative_response_time`, `negative_bytes`, `negative_retry_count`, `invalid_event_hour_range` | valeur hors plage physique | même motif |
| 5 | `invalid_environment`, `invalid_severity` | valeur hors domaine | un environnement inconnu créerait un groupe parasite dans tous les KPI |
| 6 | `unknown_app_id` | application absente du référentiel | ni équipe, ni SLA, ni RTO : aucun KPI calculable |
| 7 | `partition_date_mismatch` | `event_date` ≠ date du dossier | l'événement serait compté dans le mauvais jour |
| 8 | `event_ts_date_mismatch` | date de `event_ts` ≠ `event_date` | idem |
| 9 | `duplicate_event_id` | `event_id` déjà vu | double comptage ; on garde la première occurrence selon (`event_ts`, `source_file`, `request_id`), ordre déterministe |

Résultat attendu sur les données fournies : **0 ligne rejetée** (aucune valeur
vide hors `error_code`, aucun type invalide, aucun doublon). Les règles
restent nécessaires pour une livraison future ; elles sont couvertes par les
tests unitaires sur un mini data lake synthétique contenant des lignes
invalides (`spark/tests/`).

## 4. Règles de signalement (FLAG)

Une ligne signalée reste dans les données traitées ; la colonne `dq_flags`
(`array<string>`) liste les anomalies et `dq_flag_count` les compte.

| Indicateur | Condition | Pourquoi ne pas rejeter | Attendu (mesure préalable) |
|---|---|---|---|
| `team_id_mismatch` | `team_id` du log ≠ équipe du référentiel | les KPI utilisent `owner_team_id` du référentiel | 0 |
| `unknown_deployment_id` | déploiement absent du référentiel | l'événement reste mesurable | 0 |
| `deployment_app_mismatch` | déploiement d'une autre application | idem | 0 |
| `build_version_mismatch` | version ≠ version du déploiement | idem | 0 |
| `event_before_deployment` | `event_ts` < `deployed_at` | anomalie du générateur, pas de l'événement | **428 554** (47,6 %) |
| `endpoint_mismatch` | service ou endpoint ≠ référentiel | idem | 0 |
| `severity_status_mismatch` | sévérité incohérente avec le code (ERROR ⇔ ≥ 500, WARN ⇔ 400-499, INFO sinon) | les KPI utilisent `status_code` | 0 |
| `sla_flag_inconsistent` | `is_sla_breach` ≠ (`response_time_ms` > `sla_ms`) | les KPI utilisent `is_sla_breach_calc` | 0 |
| `missing_error_code` | statut ≥ 400 sans `error_code` | convention du producteur (≈ 50 % des erreurs sans code) | **89 761** |
| `event_hour_mismatch` | `event_hour` ≠ heure de `event_ts` | les fenêtres utilisent `event_hour` | 0 |

La région hors région principale n'est **pas** une anomalie : le trafic
multi-région est normal (2 événements sur 3) ; la colonne
`is_primary_region` permet de l'analyser.

## 5. Contrôles globaux (CHECK)

| Contrôle | Ce qui est mesuré | Attendu sur les données fournies |
|---|---|---|
| `header_conformity` | fichiers dont l'en-tête diffère de l'attendu | 0 / 90, OK |
| `expected_partitions` | jours trouvés / jours de la plage demandée | 90 / 90, OK |
| `rows_per_partition` | minimum (`affected_rows`) et maximum (`total_rows`) de lignes par jour ; `WARN` si le minimum est inférieur à la moitié du maximum | 10 000 / 10 000, OK |
| `reject_ratio` | rejets / lignes lues, `FAIL` au-delà de `--max-reject-ratio` | 0, OK |
| `day_content_fingerprint` | jours dont l'empreinte (hors `event_id`, `request_id`, dates ; heure seule pour `event_ts`) reproduit celle d'un autre jour | `WARN` : 59 / 90 (31 contenus distincts) |

Chaque règle REJECT, FLAG et CHECK produit une ligne dans
`audit/quality_checks/run_id=…` (`rule_id`, `rule_type`, `description`,
`affected_rows`, `total_rows`, `ratio`, `status`), y compris quand elle vaut 0.
Une règle REJECT ou FLAG qui touche au moins une ligne est en `WARN` ; seuls
un en-tête non conforme et le dépassement du taux de rejet sont en `FAIL`.

## 6. Stockage des rejets

`audit/rejects/run_id=<run_id>/` (Parquet), table Hive `audit_rejects` :

| Colonnes | Contenu |
|---|---|
| 30 colonnes du log | valeurs d'origine, en texte, non modifiées |
| `source_file`, `partition_date` | fichier et dossier d'origine |
| `_corrupt_record` | ligne brute si elle était mal formée |
| `rejection_reasons`, `rejection_count` | toutes les raisons et leur nombre |
| `rejected_at` | horodatage du rejet |

Si la part de rejets dépasse `--max-reject-ratio` (0,05 par défaut) : statut
`FAILED_QUALITY`, rejets et audit écrits, `processed` laissé intact, code
retour 2. Sans rejet, aucun dossier n'est créé.

Requête de diagnostic :

```sql
SELECT run_id, reason, COUNT(*) AS nb
FROM audit_rejects LATERAL VIEW explode(rejection_reasons) r AS reason
GROUP BY run_id, reason
ORDER BY run_id, nb DESC;
```

## 7. Schémas de sortie

`processed/events` : 56 colonnes + la partition `event_date`.

| Groupe | Colonnes |
|---|---|
| Log typé (31) | les 29 colonnes du log hors `event_date`, plus `owner_team_id` (équipe du référentiel) et `status_class` (`2xx`…`5xx`) |
| Référentiels (16) | `app_name`, `criticality`, `runtime`, `tier`, `primary_region`, `is_primary_region`, `team_name`, `team_domain`, `team_location`, `service_audience`, `sla_ms`, `availability_target`, `rto_minutes`, `rpo_minutes`, `deployment_strategy`, `deployed_at` |
| Dérivées (5) | `is_error_4xx`, `is_error_5xx`, `is_sla_breach_calc`, `sla_overshoot_ms`, `latency_bucket` (`within_sla`, `up_to_2x_sla`, `over_2x_sla`) |
| Qualité et traçabilité (4) | `dq_flags`, `dq_flag_count`, `run_id`, `processed_at` |

| Table | Grain | Partition |
|---|---|---|
| `app_daily_metrics` | jour × application × environnement | `event_date` |
| `team_daily_metrics` | jour × équipe propriétaire × environnement, avec budget | `event_date` |
| `deployment_metrics` | déploiement (48 lignes) | aucune |
| `incidents` | incident (heures consécutives fusionnées) | aucune |

Conventions : les taux sont des fractions entre 0 et 1, sauf
`availability_pct` (0 à 100) ; aucune valeur n'est arrondie au stockage ;
les centiles sont calculés par `percentile_approx` (précision 10 000). La
liste exacte des colonnes et des types figure dans
`hive/04_processed_tables.hql`.
