# 08 — Limites et évolutions

Les limites sont classées par origine. Pour chacune : impact, et évolution
possible si le projet passait en production.

## 1. Limites liées aux données

| Limite | Impact | Évolution |
|---|---|---|
| Indicateurs plats (≈ 8 % de 5xx, ≈ 29,7 % de dépassements pour toutes les applications) | aucun classement d'applications n'est significatif | rejouer le pipeline sur des données réelles ou un générateur différencié ; ajouter un test statistique avant tout classement |
| 31 contenus distincts pour 90 jours | tendances et incidents répétés artificiels : 177 incidents sur 186 reviennent sur les journées recopiées | le contrôle `day_content_fingerprint` pourrait devenir bloquant au-delà d'un seuil |
| 47,6 % d'événements antérieurs à leur déploiement, 4 versions simultanées | métriques DORA de changement non calculables | exiger du producteur un `deployment_id` cohérent, puis passer la règle en rejet |
| Budget 2026 seulement | coût de décembre 2025 calculé sur le budget 2026 (signalé) | historiser `team_budgets` par année |
| `trace_id` et `session_id` aléatoires | pas de traçage distribué ni d'analyse de session | corriger à la source |
| `event_ts` sans fuseau horaire | interprété en UTC (`spark.sql.session.timeZone=UTC`) | exiger un horodatage ISO 8601 avec fuseau |
| Disponibilité définie par requêtes (1 − 5xx) | toutes les applications hors cible | ajouter une disponibilité temporelle (minutes sans incident / minutes totales) |

## 2. Limites de conception

| Limite | Impact | Évolution |
|---|---|---|
| Agrégats quotidiens partitionnés par date : 90 fichiers de quelques Ko par table | petits fichiers (charge du NameNode, ouverture de fichiers) | compaction mensuelle, ou format de table (Iceberg, Delta) qui gère la compaction |
| Filtre par application sans *pruning* (fichier du jour lu en entier) | négligeable à 10 000 lignes par jour | `sortWithinPartitions("app_id")` pour exploiter les statistiques Parquet si le volume par jour augmente |
| Incidents et exports HBase recalculés sur tout l'historique à chaque run | coût qui croît avec l'historique | recalcul limité à une fenêtre glissante autour des dates traitées |
| Doublons d'`event_id` détectés dans le périmètre du run seulement | un run d'un jour ne voit pas un `event_id` déjà présent un autre jour | index des `event_id` déjà traités (table HBase ou jointure anti avec `processed/events`) |
| Seuils d'incident calibrés sur des données synthétiques | à recalibrer sur des données réelles | seuils par application ou par criticité, en restant paramétrables |
| Incident = signal statistique horaire | pas de notion de panne déclarée, ni de date de résolution | rapprochement avec un outil de gestion d'incidents |
| `run_cost_per_1k_events` stocké par environnement | budget du jour rapporté séparément à prod et à préprod ; corrigé à la lecture par la requête Q4b | calculer l'indicateur par équipe et par jour dès Spark |
| `percentile_approx` | centiles approchés (précision 10 000) | suffisant pour un suivi ; calcul exact si un contrat l'exige |
| HBase : requêtes 5xx seulement, 7 derniers jours pour le statut et les dépassements | les autres recherches passent par Hive (quelques dizaines de secondes dans Docker) | élargir si un besoin de support le justifie |
| Tables HBase supprimées et recréées à chaque chargement | indisponibilité courte, pas d'incrémental | chargement incrémental par HFiles (`-Dimporttsv.bulk.output` puis `completebulkload`) |

## 3. Limites d'exploitation

| Limite | Impact | Évolution |
|---|---|---|
| Pas d'ordonnanceur : `run_all.sh` séquentiel | pas de reprise automatique ni de planification | DAG Airflow ou Oozie reprenant les mêmes scripts |
| Pas de verrou entre deux runs sur la même base | deux runs simultanés pourraient écrire les mêmes partitions | fichier de verrou dans HDFS, ou ordonnanceur qui interdit la concurrence |
| Mode `cluster` : code retour générique de `spark-submit` | YARN ne transmet pas le code 2 (`FAILED_QUALITY`) du driver | déjà traité : `02_run_spark.sh` lit le statut dans `audit/runs_json` après la soumission ; un ordonnanceur ferait de même |
| Permissions HDFS inactives dans Docker | la lecture seule de `raw` n'est garantie que sur le cluster | — |
| Pas d'authentification forte (Kerberos), ni de politique d'accès fine | acceptable en contexte pédagogique | Kerberos et Ranger sur un cluster de production |
| Hive en MapReduce dans Docker | requêtes lentes (dizaines de secondes) | Tez ou Spark comme moteur Hive, ou Spark SQL |
| Contrôle d'en-tête strict | tout ajout de colonne par le producteur bloque le pipeline | schémas versionnés et règle d'évolution explicite |

## 4. Évolutions prioritaires

Si le projet continuait, dans cet ordre :

1. **Données réelles ou différenciées** : sans elles, les indicateurs et les
   incidents ne peuvent pas être interprétés.
2. **Ordonnancement et verrou** : planifier un run quotidien sur la veille
   (`--start-date` = `--end-date` = J−1), ce que le pipeline permet déjà.
3. **Compaction** des agrégats et passage à un format de table transactionnel.
4. **Alertes** : publier les incidents P1 vers un canal d'astreinte à partir
   de `processed_incidents`.
5. **Qualité déclarative** : décrire les règles dans un fichier de
   configuration plutôt que dans le code.
