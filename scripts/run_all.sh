#!/usr/bin/env bash
# Chaîne complète : chargement HDFS -> job Spark -> tables Hive -> tables HBase.
# Arrêt à la première étape en échec ; durée de chaque étape affichée à la fin.
# Usage : scripts/run_all.sh docker|cluster [options du job Spark]
#   ex. : scripts/run_all.sh docker 2>&1 | tee run_all_docker.log
set -euo pipefail
SCRIPTS_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=lib.sh
. "$SCRIPTS_DIR/lib.sh"

load_env "${1:-}"
shift
TIMINGS=()

run_step() {
  local label="$1" start=$SECONDS
  shift
  log "===== Étape $label ====="
  if ! bash "$@"; then
    die "étape « $label » en échec après $((SECONDS - start)) s : chaîne interrompue"
  fi
  TIMINGS+=("$(printf '%-22s %6d s' "$label" $((SECONDS - start)))")
}

main() {
  local line
  run_step "01 chargement HDFS" "$SCRIPTS_DIR/01_load_hdfs.sh" "$ENV_NAME"
  run_step "02 job Spark" "$SCRIPTS_DIR/02_run_spark.sh" "$ENV_NAME" "$@"
  run_step "03 tables Hive" "$SCRIPTS_DIR/03_create_hive.sh" "$ENV_NAME"
  run_step "04 tables HBase" "$SCRIPTS_DIR/04_load_hbase.sh" "$ENV_NAME"
  log "Chaîne terminée en $SECONDS s. Durée par étape :"
  for line in "${TIMINGS[@]}"; do
    log "  $line"
  done
  log "Démonstration : scripts/05_demo.sh $ENV_NAME --quick"
}

main "$@"
