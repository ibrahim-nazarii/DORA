# 07 — Analyse des résultats

Deux sortes de chiffres figurent ici :

- **mesurés** : obtenus en profilant les CSV fournis avant d'écrire le
  pipeline ; ils ont guidé les décisions de [00-decisions.md](00-decisions.md) ;
- **observés** : produits par un run complet du pipeline (Spark 3.5.8 en mode
  `local[4]`, run `run_20261210T203443Z` du 10/12/2026), avec la requête qui
  permet de les retrouver. Le traitement est déterministe : un run sur Docker
  ou sur le cluster doit redonner exactement les mêmes valeurs, ce qu'a
  confirmé le run Docker/YARN `run_20261210T205516Z` (mêmes volumes, mêmes
  signalements, 186 incidents). Seules les durées dépendent de
  l'environnement (voir [03](03-partitionnement-et-performance.md)).

## 1. Volumes

| Indicateur | Valeur | Nature |
|---|---|---|
| Période | 2025-12-01 → 2026-02-28 (90 jours) | mesuré |
| Événements | 900 000 (10 000 par jour ; 310 000 en décembre, 310 000 en janvier, 280 000 en février) | mesuré |
| Production / préproduction | 75 % / 25 % | mesuré |
| Applications / équipes / déploiements | 12 / 6 / 48 | mesuré |
| Valeurs vides (hors `error_code`), erreurs de type, doublons | 0 | mesuré |
| Lignes rejetées | 0 attendu ; observé : 0 | `audit_runs.rejected_rows` |
| Lignes avec au moins un signalement | 475 516 (52,8 %) | `audit_runs.flagged_rows` |
| `event_before_deployment` | 428 554 attendu ; observé : 428 554 | `audit_quality_checks` |
| `missing_error_code` | 89 761 attendu (180 423 erreurs ≥ 400 − 90 662 codes renseignés) ; observé : 89 761 | `audit_quality_checks` |

## 2. Constat 1 — Des indicateurs plats par construction

| Indicateur (toutes applications) | Moyenne | Écart entre applications |
|---|---|---|
| Taux de 5xx | ≈ 8,0 % | 7,63 % à 8,35 % |
| Taux de 4xx | ≈ 12,1 % | — |
| Taux de dépassement SLA | ≈ 29,7 % | 29,08 % à 30,05 % |

**Interprétation.** Aucune application ne se distingue : l'écart maximal est
de 0,7 point sur les 5xx et de 1 point sur le SLA. Le classement de la
requête Q2a (« applications les plus en erreur ») est donc du bruit et ne doit
pas être présenté comme un diagnostic. Le taux de dépassement est le même
pour un SLA de 250 ms et de 1 500 ms : le générateur produit
vraisemblablement des latences relatives au SLA de chaque application, avec
une probabilité de dépassement fixe. Le pipeline calcule correctement des indicateurs ; ce sont les données
qui ne contiennent pas de signal différenciant.

## 3. Constat 2 — Aucune application n'atteint sa cible de disponibilité

| | Valeur |
|---|---|
| Disponibilité mesurée (1 − taux de 5xx) | ≈ 92 % pour chaque application |
| Cible (`sla_contracts`) | 99,5 % (applications critiques), 99,0 % (autres) |
| Budget d'erreur autorisé | 0,5 % ou 1 % de 5xx |
| Dépassement du budget | facteur 8 (cible 99,0 %) à 16 (cible 99,5 %) |
| Lignes `availability_target_met = true` en prod | 0 attendu ; observé : 0 sur 1 080 (12 applications × 90 jours) |
| Disponibilité par application sur la période (prod) | de 91,60 % à 92,44 % |

**Interprétation.** Avec une définition par requêtes (part des réponses non
5xx), toutes les applications sont hors contrat tous les jours. Dans un
contexte réel, ce serait un incident majeur permanent ; ici, c'est un artefact
du générateur. Nous gardons cette définition, simple et vérifiable, et le
signalons. Une disponibilité mesurée dans le temps (minutes sans incident)
donnerait un autre chiffre : voir [08](08-limites-et-evolutions.md).

## 4. Constat 3 — 31 journées distinctes pour 90 jours

L'empreinte de contenu de chaque journée (hors `event_id`, `request_id` et
date) montre que les journées sont recopiées avec des dates décalées :

| Groupe de journées identiques | Nombre de groupes | Jours |
|---|---:|---:|
| 1er–10 déc. = 1er–10 janv. = 11–20 janv. = 1er–10 févr. | 10 groupes de 4 | 40 |
| 11–21 déc. = 21–31 janv. = 11–21 févr. | 11 groupes de 3 | 33 |
| 22–28 déc. = 22–28 févr. | 7 groupes de 2 | 14 |
| 29, 30, 31 déc. | 3 jours uniques | 3 |
| **Total** | **31 contenus distincts** | **90** |

Soit 59 journées qui répètent une journée déjà vue (90 − 31).

**Interprétation.** Le générateur a vraisemblablement été relancé avec la
même graine ; seuls les dates et les identifiants (`event_id` en UUID v4,
`request_id`) changent. Conséquences :

- toute tendance temporelle (évolution mensuelle, effet d'un déploiement) est
  artificielle ;
- les fenêtres horaires d'une journée recopiée sont identiques, donc les
  incidents se répètent. Exemple vérifié sur les CSV : pour `datalake-ingest`
  en production, 10 h (28 événements, 7 réponses 5xx, 25 %) et 11 h
  (30 événements, 8 réponses 5xx, 26,7 %) dépassent le seuil le 2 décembre,
  le 2 janvier, le 12 janvier et le 2 février ; le même incident de
  2 heures (120 min > RTO de 60 min, donc P1) doit donc apparaître quatre
  fois (`datalake-ingest#2025120210`, `…#2026010210`, `…#2026011210`,
  `…#2026020210`), à vérifier après exécution dans `processed_incidents` ;
- la règle `duplicate_event_id` ne voit rien, les identifiants étant
  différents. Seul le contrôle `day_content_fingerprint` le détecte ; il est
  en `WARN` et non en rejet, car chaque ligne prise isolément est valide.

## 5. Constat 4 — Des déploiements incohérents

- Les 48 déploiements (4 par application) ont lieu les 5, 10, 15 et
  20 janvier 2026 à 09:00.
- 47,6 % des événements (428 554) citent un déploiement **pas encore
  effectué** : tout décembre et le début de janvier.
- Chaque événement tire au hasard l'un des 4 déploiements de son application :
  4 versions tournent en même temps.

**Interprétation.** `deployment_metrics` ne peut pas mesurer l'effet d'un
déploiement (avant/après), et les indicateurs DORA « taux d'échec des
changements » et « délai de mise en production » ne sont pas calculables de
façon fiable. Ces lignes sont signalées (`event_before_deployment`) et non
rejetées ([D3](00-decisions.md#d3--deux-niveaux-de-qualité--rejet-et-signalement)).
Écart de taux de 5xx entre les 48 déploiements : de 7,11 % à 8,63 % (taux de
dépassement SLA : de 28,1 % à 30,6 %), soit la même dispersion aléatoire
qu'entre applications : aucune version ne se distingue
(`processed_deployment_metrics`).

## 6. Autres constats

| Constat | Mesure | Traitement |
|---|---|---|
| Préproduction | 25 % des événements | colonne `environment` partout ; SLA, disponibilité et incidents sur `prod` ([D9](00-decisions.md#d9--périmètre-des-indicateurs--environment-conservé-analyse-sur-prod)) ; prod / préprod : 5xx 7,96 % / 7,96 %, dépassements SLA 29,73 % / 29,53 %, temps moyen 647,5 / 645,6 ms : distributions identiques |
| Budget | `team_budgets` ne contient que 2026, les logs commencent en décembre 2025 | jointure sur l'équipe seule, `budget_year_mismatch = true` sur les 31 jours de décembre |
| Coût indicatif | `daily_run_budget = run_budget / 365` : de 493,15 € (Support) à 1 671,23 € (Data Platform) par jour | dans `team_daily_metrics`, `run_cost_per_1k_events` est stocké par ligne équipe × environnement : le budget du jour y est rapporté à chaque environnement séparément. La requête Q4b le recalcule une fois par équipe et par jour, sur 2026 seulement ; moyenne pour 1 000 événements : Data Platform 1 002,70 €, Risk 849,60 €, Payments 696,56 €, Identity 594,63 €, Mobile 492,75 €, Support 294,85 € (le volume étant identique d'une équipe à l'autre, l'écart reflète uniquement le budget) |
| `trace_id`, `session_id` | valeurs aléatoires qui se répètent entre applications et entre jours | inutilisables pour corréler ; les recherches passent par `request_id` (unique, date encodée) |
| Région | différente de `primary_region` pour 2 événements sur 3, au hasard | trafic multi-région normal : colonne `is_primary_region`, pas de signalement |
| Référentiels | `services` en relation 1:1 avec `applications` ; `services.criticality` duplique `applications.criticality` | criticité lue dans `applications` uniquement |

## 7. Calibrage de la détection d'incidents

Distribution mesurée sur les **25 920 fenêtres** de production
(12 applications × 90 jours × 24 heures) :

| Mesure par fenêtre | p50 | p90 | p99 | max |
|---|---:|---:|---:|---:|
| Événements | 26 | 33 | 39 | 54 |
| Taux de 5xx | 7,4 % | 15,4 % | 23,1 % | — |
| Taux de dépassement SLA | 29,6 % | 41,7 % | 52,2 % | — |
| Rapport p95 / `sla_ms` | 2,79 (médiane) | — | — | — |

Règles candidates (fenêtres d'au moins 10 événements) :

| Règle | Fenêtres signalées | Part | Verdict |
|---|---:|---:|---|
| p95 > `sla_ms` | quasi toutes | ≈ 100 % | inutilisable |
| dépassement SLA ≥ 50 % | 574 | 2,21 % | trop de bruit |
| taux de 5xx ≥ 25 % | 159 | 0,61 % | **retenue** |
| dépassement SLA ≥ 60 % | 37 | 0,14 % | **retenue** |
| taux de 5xx ≥ 30 % | 26 | 0,10 % | trop restrictive |

Règle retenue ([D10](00-decisions.md#d10--définition-dun-incident)) :
≥ 10 événements **et** (5xx ≥ 25 % **ou** dépassement ≥ 60 %). Les deux seuils
sont juste au-delà du 99e centile. Au plus 159 + 37 = 196 fenêtres signalées
(moins si certaines remplissent les deux conditions), puis fusion des heures
consécutives.

**Interprétation honnête.** Les données étant plates, les fenêtres retenues
sont des fluctuations aléatoires et non des pannes : la démonstration porte
sur le mécanisme (fenêtrage, seuils paramétrables, fusion, comparaison au
RTO, identifiant stable), pas sur la fragilité d'une application.

### Résultats observés

| Indicateur | Valeur | Requête |
|---|---|---|
| Fenêtres signalées (total / `ERROR_RATE` / `SLA_BREACH` / les deux) | 193 / 156 / 34 / 3 | `SUM(incident_window_count)` dans `processed_team_daily_metrics` |
| Nombre d'incidents | 186 (7 incidents regroupent 2 heures consécutives) | `SELECT COUNT(*) FROM processed_incidents` |
| Durée min / médiane / max | 60 / 60 / 120 min | `duration_minutes` |
| Incidents dépassant le RTO (60 min) | 7, tous de 120 min | `WHERE rto_breached` |
| Répartition P1 / P2 / P3 | 56 / 48 / 82 | `GROUP BY severity` |
| Répartition par déclencheur | `ERROR_RATE` 149, `SLA_BREACH` 31, `MIXED` 6 | `GROUP BY trigger_type` |
| Applications les plus touchées | `risk-engine` 22, `datalake-ingest` 20, `notification-api` 19 … `fraud-detector` 9 (≈ 15,5 en moyenne : écart compatible avec le hasard) | `GROUP BY app_id` |
| Incidents répétés sur des journées recopiées | 177 sur 186 (95 %) appartiennent à 51 motifs (même application, même heure, même durée) présents sur plusieurs dates, ex. `notification-api` à 22 h sur 7 dates | même `app_id` et même heure de début sur des dates d'un même groupe (section 4) |

**Interprétation.** Seuls 9 incidents sont propres à une date : la liste
reflète d'abord la recopie des journées par le générateur. Le détecteur se
comporte comme prévu (≈ 0,7 % des fenêtres signalées, seuils exacts testés),
mais un classement des applications par nombre d'incidents n'a pas plus de
sens que le classement par taux d'erreur.

Rappel de sévérité : P1 si l'application est critique (`payment-api`,
`auth-service`, `risk-engine`) ou si la durée dépasse le RTO, P2 si elle est
`high`, P3 sinon.

## 8. Synthèse

| Ce que le projet démontre | Ce que les données ne permettent pas de conclure |
|---|---|
| Chaîne complète, rejouable et tracée de 900 000 événements | qu'une application est plus fiable qu'une autre |
| Contrôles qualité qui détectent les incohérences réelles du jeu (déploiements, journées recopiées, budget) | l'effet d'un déploiement ou une tendance dans le temps |
| Détection d'incidents calibrée sur la distribution mesurée | qu'un incident détecté correspond à une panne réelle |
| Consultation rapide dans HBase reliée aux partitions HDFS | une corrélation entre services par `trace_id` |
