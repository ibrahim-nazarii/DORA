# 10 — Organisation de l'équipe

Groupe de trois : P1, P2, P3 (noms à compléter). Le découpage suit la chaîne
de traitement, avec une interface écrite entre chaque partie : le contrat
technique (chemins, colonnes, types, clés HBase, options des scripts) fixé
avant d'écrire le code.

## 1. Répartition

| | P1 — Ingestion, qualité, audit | P2 — Indicateurs, incidents, Hive | P3 — HBase, scripts, démonstration |
|---|---|---|---|
| Spark | `schemas.py`, `io.py`, `quality.py`, `audit.py`, `jobs/dora_pipeline_job.py` | `transforms.py`, `metrics.py`, `incidents.py` | `hbase_export.py` |
| Autres fichiers | `scripts/01_load_hdfs.sh` (manifeste) | `hive/*.hql`, `scripts/03_create_hive.sh` (contrôle des partitions) | `hbase/*.rb`, `conf/*.env`, `scripts/lib.sh`, `00`, `02`, `04`, `05`, `run_all.sh`, `local_test.sh` |
| Tests | lecture, typage, chaque règle REJECT et FLAG, résumé de run | jointures, agrégats, fenêtres et fusion d'incidents | format des exports TSV, sel et clés |
| Documentation | [02](02-schemas-et-qualite.md), [06](06-audit-et-tracabilite.md) | [03](03-partitionnement-et-performance.md), [04](04-hive.md), [07](07-analyse-des-resultats.md) | [05](05-hbase.md), [09](09-demo-10-minutes.md), [README](../README.md) |
| Démonstration | 0:00–4:30 | 4:30–7:00 | 7:00–10:00 |

Documents communs, rédigés ensemble et relus par les trois :
[00-decisions.md](00-decisions.md), [01-architecture.md](01-architecture.md),
[08-limites-et-evolutions.md](08-limites-et-evolutions.md) et ce document.

Chacun exécute la chaîne complète au moins une fois **sur son propre compte du
cluster** : base Hive et namespace HBase sont propres à chaque utilisateur
(`dora08_<id>`), il n'y a donc pas de collision.

## 2. Livrables et critère de fin

| Personne | Livrable | Terminé quand |
|---|---|---|
| P1 | données brutes chargées et manifeste | `01_load_hdfs.sh` rejoué deux fois sans erreur ni doublon ; 96 lignes de manifeste au premier chargement (90 logs + 6 référentiels) |
| P1 | événements valides, rejets, contrôles, résumé de run | tests verts ; sur les données fournies : 0 rejet, 428 554 `event_before_deployment`, 89 761 `missing_error_code` |
| P2 | `processed/*` et incidents | un fichier par date ; incidents dans la fourchette attendue (≈ 150 à 200) ; seuils paramétrables |
| P2 | 17 tables Hive et requêtes | contrôle de partitions `OK` pour les 4 tables ; `EXPLAIN DEPENDENCY` montre 1 partition contre 90 |
| P3 | tables HBase chargées | lignes importées : 84 statuts (12 applications × 7 versions), 71 619 requêtes 5xx, ≈ 15 000 à 16 000 dépassements ; chaque table HBase égale à son export |
| P3 | scripts Docker et cluster | `run_all.sh docker` et `run_all.sh cluster` réussis de bout en bout depuis un environnement vierge |
| P3 | démonstration | deux répétitions chronométrées sous 10 minutes ; captures du plan B |

## 3. Jalons

Dates relatives à la soutenance (J0), à fixer dès le lancement.

| Jalon | Contenu | Validation |
|---|---|---|
| J−21 | contrat technique et registre des décisions (D1 à D14) validés | relecture à trois |
| J−17 | lecture, typage, règles qualité et tests en local | `scripts/local_test.sh` vert |
| J−14 | pipeline complet en local (événements, agrégats, incidents, exports) | run local sur une copie du data lake |
| J−10 | premier `run_all.sh docker` complet ; Hive et HBase chargés | contrôles de partitions `OK` |
| J−7 | `run_all.sh cluster` sur le compte de chacun | trois runs `SUCCESS` dans `audit_runs` |
| J−4 | documentation complète, valeurs « à compléter » renseignées | relecture croisée |
| J−3 | séance de questions croisées (section 5) | chacun défend une décision d'un autre |
| J−1 | répétition générale, captures du plan B | démo sous 10 minutes |

## 4. Relecture croisée

Chaque contribution est relue par la personne qui **consomme** sa sortie :

| Auteur | Relecteur | Pourquoi |
|---|---|---|
| P1 | P2 | P2 utilise le DataFrame validé et les colonnes typées |
| P2 | P3 | P3 exporte incidents et agrégats vers HBase |
| P3 | P1 | P1 exécute les scripts sur son compte du cluster |

Points vérifiés à chaque relecture :

- noms, types et ordre des colonnes conformes au contrat ;
- tests locaux verts (`scripts/local_test.sh`) ;
- aucun chemin ni utilisateur codé en dur (tout passe par `conf/*.env` ou
  `--base-path`) ;
- scripts rejouables sans effet de bord ;
- documentation mise à jour dans la même modification ;
- aucun chiffre inventé : les valeurs non mesurées restent « à mesurer
  sur Docker ».

## 5. Préparer la soutenance

Le critère « Autonomie » évalue la capacité à justifier les choix sans suivre
une recette. Il se prépare ainsi :

- Chacun sait expliquer les 14 décisions, pas seulement les siennes.
- À J−3, chacun prépare trois questions difficiles sur la partie d'un autre
  (par exemple : « pourquoi pas de TTL ? », « que se passe-t-il si un fichier
  brut est livré deux fois ? », « pourquoi 25 % et pas 20 % ? ») ; on y répond
  sans support.
- Le tableau des questions probables de
  [09-demo-10-minutes.md](09-demo-10-minutes.md#3-questions-probables) sert
  de base.

## 6. Organisation Git proposée

- Branche `main` protégée : on n'y pousse que par *pull request* relue.
- Une branche par sujet, préfixée par la personne : `p1/regles-qualite`,
  `p2/incidents`, `p3/import-hbase`.
- Petites *pull requests* (un module et ses tests), fusion par *squash*.
- Messages de commit en français, à l'impératif : « Ajoute la règle
  duplicate_event_id ».
- Non versionnés (`.gitignore`) : `datalake/` (fourni par l'enseignant),
  `spark/dist/`, `__pycache__/`, `.pytest_cache/`.
- Versionnés : `docs/captures/` (sorties texte et copies d'écran du plan B).
- Étiquette `rendu-v1` sur le commit remis ; toute correction ultérieure
  donne `rendu-v1.1`.
