#!/usr/bin/env bash
# Démonstration live : requêtes Hive puis consultations HBase (hbase/02_demo_lookups.rb).
# Usage : scripts/05_demo.sh docker|cluster [--quick] [--pruning]
#   (défaut)   hive/10_analyses.hql complet (plusieurs jobs MapReduce, quelques minutes)
#   --quick    deux requêtes Hive sans MapReduce (dernier run, incidents hors RTO)
#   --pruning  ajoute hive/11_partition_pruning.hql (requête filtrée ou non par partition)
set -euo pipefail
# shellcheck source=lib.sh
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

load_env "${1:-}"
shift
QUICK=false
PRUNING=false
for arg in "$@"; do
  case "$arg" in
    --quick) QUICK=true ;;
    --pruning) PRUNING=true ;;
    *) die "option inconnue : $arg (options : --quick, --pruning)" ;;
  esac
done
require_cmd beeline hbase hdfs
init_work_dir

# Dernier run_id écrit par Spark (tri par date de modification, le plus récent en tête).
latest_run_id() {
  hdfs dfs -ls -t "$BASE/audit/runs" | awk -F'run_id=' 'NF > 1 && !found { print $2; found = 1 }'
}

# Requêtes servies par une simple lecture de fichiers (fetch task) : réponse en quelques secondes.
hive_quick() {
  local run_id
  run_id="$(latest_run_id)"
  [[ -n "$run_id" ]] || die "aucun run dans $BASE/audit/runs : lancer d'abord 02_run_spark.sh"
  log "Hive : résumé du run $run_id et incidents ayant dépassé le RTO"
  beeline_run --silent=true -e "
SELECT run_id, status, input_rows, valid_rows, rejected_rows, flagged_rows, incident_count, duration_seconds
FROM $HIVE_DB.audit_runs
WHERE run_id = '$run_id';
SELECT incident_id, severity, trigger_type, duration_minutes, rto_minutes
FROM $HIVE_DB.processed_incidents
WHERE rto_breached = true
LIMIT 10;"
}

main() {
  if [[ "$QUICK" == true ]]; then
    hive_quick
  else
    beeline_file hive/10_analyses.hql
  fi
  if [[ "$PRUNING" == true ]]; then
    beeline_file hive/11_partition_pruning.hql
  fi
  log "HBase : consultations par clé dans le namespace $HBASE_NS"
  hbase_script hbase/02_demo_lookups.rb
  log "Démonstration terminée"
}

main
